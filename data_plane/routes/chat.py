"""Full Tomato AI Gateway hot path: POST /v1/chat/completions.

Pipeline order:
  1. Authenticate API key (Redis cache -> Postgres fallback)
  2. Sliding-window RPM rate limit (Redis -> 429 + Retry-After)
  3. Budget pre-flight check (Redis -> 429)
  4. PII redaction (English + Hindi Devanagari) BEFORE provider & logs
  5. Blocked-topics policy check (-> 400 policy_violation)
  6. Semantic cache lookup (Pinecone, team-isolated, entity-guarded)
  7. Policy routing + X-Tomato-Chaos header + retries + circuit breaker + fallback
  8. JSON-schema validation with 1 automatic repair retry (when json_schema requested)
  9. Non-blocking trace emission to Redis Streams (hot path ends here)
"""

import asyncio
import json
import time
import uuid
from typing import AsyncIterator

from fastapi import APIRouter, Depends, Header, Request
from fastapi.responses import JSONResponse, StreamingResponse

from data_plane.auth import AuthContext, authenticate_request
from data_plane.cache.semantic_cache import lookup_cache, store_cache
from data_plane.guardrails.pii import redact_messages
from data_plane.guardrails.schema_validator import (
    build_repair_request,
    extract_json_schema,
    validate_json_output,
)
from data_plane.guardrails.topics import check_blocked_topics
from data_plane.limits.budget import check_budget
from data_plane.limits.rate_limiter import check_rate_limit
from data_plane.providers.base import ProviderError
from data_plane.routing.router import (
    circuit_breaker,
    execute_with_fallback,
    parse_chaos_header,
    resolve_candidates,
    stream_with_fallback,
)
from data_plane.routing.shadow import fire_shadow_request
from data_plane.schemas import ChatCompletionRequest
from data_plane.trace.producer import emit_trace
from shared_code.pricing_table import calculate_cost_inr

router = APIRouter(prefix="/v1", tags=["chat"])


def _error_json(status_code: int, message: str, err_type: str, code: str, headers: dict[str, str] | None = None) -> JSONResponse:
    return JSONResponse(
        status_code=status_code,
        headers=headers or {},
        content={
            "error": {
                "message": message,
                "type": err_type,
                "param": None,
                "code": code,
            }
        },
    )


def _preview_text(messages) -> str:
    for m in reversed(messages):
        if m.role == "user" and isinstance(m.content, str):
            return m.content[:240]
    return ""


@router.post("/chat/completions")
async def chat_completions(
    payload: ChatCompletionRequest,
    request: Request,
    auth: AuthContext = Depends(authenticate_request),
    x_tomato_chaos: str | None = Header(default=None, alias="X-Tomato-Chaos"),
    x_tomato_prompt_version_id: str | None = Header(default=None, alias="X-Tomato-Prompt-Version-Id"),
    x_tomato_shadow_model: str | None = Header(default=None, alias="X-Tomato-Shadow-Model"),
):
    started = time.perf_counter()
    request_id = f"req-{uuid.uuid4().hex[:20]}"
    http_client = request.app.state.http_client
    chaos_fail = parse_chaos_header(x_tomato_chaos)

    # 1. RPM Rate Limit (per API key)
    allowed, retry_after = await check_rate_limit(str(auth.api_key_id), auth.rpm_limit)
    if not allowed:
        latency_ms = int((time.perf_counter() - started) * 1000)
        asyncio.create_task(
            emit_trace(
                {
                    "request_id": request_id,
                    "team_id": str(auth.team_id),
                    "api_key_id": str(auth.api_key_id),
                    "requested_model": payload.model,
                    "routing_policy": auth.default_policy,
                    "latency_ms": latency_ms,
                    "status_code": 429,
                    "error_type": "rate_limit_exceeded",
                }
            )
        )
        return _error_json(
            429,
            f"Rate limit exceeded ({auth.rpm_limit} RPM). Retry after {retry_after}s.",
            "rate_limit_error",
            "rate_limit_exceeded",
            headers={"Retry-After": str(retry_after)},
        )

    # 2. Budget Pre-flight Check (per team)
    budget_ok, budget_reason = await check_budget(
        str(auth.team_id),
        auth.budget_inr,
        auth.spent_inr,
        auth.token_budget,
    )
    if not budget_ok:
        latency_ms = int((time.perf_counter() - started) * 1000)
        asyncio.create_task(
            emit_trace(
                {
                    "request_id": request_id,
                    "team_id": str(auth.team_id),
                    "api_key_id": str(auth.api_key_id),
                    "requested_model": payload.model,
                    "routing_policy": auth.default_policy,
                    "latency_ms": latency_ms,
                    "status_code": 429,
                    "error_type": "budget_exceeded",
                }
            )
        )
        return _error_json(429, budget_reason or "Team budget exceeded.", "budget_error", "budget_exceeded")

    # 3. Guardrail: PII Redaction (English + Hindi) BEFORE provider & logs
    safe_messages, pii_count = redact_messages(payload.messages)
    safe_req = payload.model_copy(update={"messages": safe_messages})
    redacted_preview = _preview_text(safe_messages)

    # 4. Guardrail: Blocked Topics Policy
    topic_ok, matched_topic = check_blocked_topics(safe_messages, auth.blocked_topics)
    if not topic_ok:
        latency_ms = int((time.perf_counter() - started) * 1000)
        asyncio.create_task(
            emit_trace(
                {
                    "request_id": request_id,
                    "team_id": str(auth.team_id),
                    "api_key_id": str(auth.api_key_id),
                    "requested_model": payload.model,
                    "routing_policy": auth.default_policy,
                    "pii_redacted_count": pii_count,
                    "latency_ms": latency_ms,
                    "status_code": 400,
                    "error_type": "blocked_topic",
                    "redacted_prompt_preview": redacted_preview,
                }
            )
        )
        return _error_json(
            400,
            f"Request blocked by team content policy (topic: '{matched_topic}').",
            "policy_violation",
            "blocked_topic",
        )

    # 5. Semantic Cache Lookup (strictly isolated by team_id)
    if not safe_req.stream:
        cached = await lookup_cache(str(auth.team_id), safe_req, http_client)
        if cached is not None:
            latency_ms = int((time.perf_counter() - started) * 1000)
            asyncio.create_task(
                emit_trace(
                    {
                        "request_id": request_id,
                        "team_id": str(auth.team_id),
                        "api_key_id": str(auth.api_key_id),
                        "prompt_version_id": x_tomato_prompt_version_id,
                        "requested_model": payload.model,
                        "routed_model": cached.get("model"),
                        "provider": "cache",
                        "routing_policy": auth.default_policy,
                        "prompt_tokens": 0,
                        "completion_tokens": 0,
                        "total_tokens": 0,
                        "cost_inr": 0.0,
                        "latency_ms": latency_ms,
                        "cache_hit": True,
                        "pii_redacted_count": pii_count,
                        "status_code": 200,
                        "redacted_prompt_preview": redacted_preview,
                    }
                )
            )
            return JSONResponse(
                content=cached,
                headers={"X-Tomato-Cache": "HIT", "X-Tomato-Request-Id": request_id},
            )

    # 6. Resolve routing candidates (with optional A/B routing when model == "auto")
    candidates = resolve_candidates(safe_req.model, auth.default_policy)

    # Optional shadow request sent in the background without blocking the caller.
    if x_tomato_shadow_model:
        asyncio.create_task(
            fire_shadow_request(
                safe_req,
                x_tomato_shadow_model,
                http_client,
                on_complete=lambda s: emit_trace(
                    {
                        "request_id": f"{request_id}-shadow",
                        "team_id": str(auth.team_id),
                        "api_key_id": str(auth.api_key_id),
                        "requested_model": x_tomato_shadow_model,
                        "routed_model": s["model"],
                        "provider": s["provider"],
                        "routing_policy": "shadow",
                        "prompt_tokens": s["prompt_tokens"],
                        "completion_tokens": s["completion_tokens"],
                        "total_tokens": s["prompt_tokens"] + s["completion_tokens"],
                        "cost_inr": s["cost_inr"],
                        "latency_ms": s["latency_ms"],
                        "shadow_model": x_tomato_shadow_model,
                        "status_code": s["status_code"],
                    }
                ),
            )
        )

    # 7A. Non-streaming path
    if not safe_req.stream:
        try:
            result, meta = await execute_with_fallback(
                safe_req,
                candidates,
                http_client,
                chaos_fail_providers=chaos_fail,
            )
        except ProviderError as err:
            latency_ms = int((time.perf_counter() - started) * 1000)
            asyncio.create_task(
                emit_trace(
                    {
                        "request_id": request_id,
                        "team_id": str(auth.team_id),
                        "api_key_id": str(auth.api_key_id),
                        "prompt_version_id": x_tomato_prompt_version_id,
                        "requested_model": payload.model,
                        "routing_policy": auth.default_policy,
                        "pii_redacted_count": pii_count,
                        "latency_ms": latency_ms,
                        "status_code": err.status_code,
                        "error_type": f"{err.provider}_error",
                        "redacted_prompt_preview": redacted_preview,
                    }
                )
            )
            return _error_json(err.status_code, err.message, "upstream_provider_error", f"{err.provider}_{err.status_code}")

        # 8. Guardrail: JSON-schema validation with exactly ONE automatic repair retry
        schema_repaired = False
        schema = extract_json_schema(safe_req.response_format)
        if schema:
            content = ((result.get("choices") or [{}])[0].get("message") or {}).get("content") or ""
            valid, err_msg = validate_json_output(content, schema)
            if not valid:
                repair_req = build_repair_request(safe_req, content, err_msg or "Invalid JSON", schema)
                try:
                    result, meta = await execute_with_fallback(
                        repair_req,
                        candidates,
                        http_client,
                        chaos_fail_providers=chaos_fail,
                        max_retries=0,
                    )
                    schema_repaired = True
                except ProviderError:
                    pass

        usage = result.get("usage") or {}
        prompt_tokens = int(usage.get("prompt_tokens", 0))
        completion_tokens = int(usage.get("completion_tokens", 0))
        total_tokens = int(usage.get("total_tokens", prompt_tokens + completion_tokens))
        cost_inr = calculate_cost_inr(meta["model"], prompt_tokens, completion_tokens)
        latency_ms = int((time.perf_counter() - started) * 1000)

        # Store in semantic cache asynchronously
        asyncio.create_task(store_cache(str(auth.team_id), safe_req, result, http_client))

        # Emit trace asynchronously so DB writes stay off the request path.
        asyncio.create_task(
            emit_trace(
                {
                    "request_id": request_id,
                    "team_id": str(auth.team_id),
                    "api_key_id": str(auth.api_key_id),
                    "prompt_version_id": x_tomato_prompt_version_id,
                    "requested_model": payload.model,
                    "routed_model": meta["model"],
                    "provider": meta["provider"],
                    "routing_policy": auth.default_policy,
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                    "total_tokens": total_tokens,
                    "cost_inr": float(cost_inr),
                    "latency_ms": latency_ms,
                    "cache_hit": False,
                    "fallback_used": meta["fallback_used"],
                    "fallback_from": meta["fallback_from"],
                    "pii_redacted_count": pii_count,
                    "schema_repaired": schema_repaired,
                    "status_code": 200,
                    "redacted_prompt_preview": redacted_preview,
                }
            )
        )

        return JSONResponse(
            content=result,
            headers={
                "X-Tomato-Cache": "MISS",
                "X-Tomato-Provider": meta["provider"],
                "X-Tomato-Fallback": str(meta["fallback_used"]).lower(),
                "X-Tomato-Request-Id": request_id,
            },
        )

    # 7B. Streaming SSE path (commits only after first chunk succeeds)
    try:
        first_chunk, stream_iter, meta = await stream_with_fallback(
            safe_req,
            candidates,
            http_client,
            chaos_fail_providers=chaos_fail,
        )
        ttft_ms = int((time.perf_counter() - started) * 1000)
    except ProviderError as err:
        latency_ms = int((time.perf_counter() - started) * 1000)
        asyncio.create_task(
            emit_trace(
                {
                    "request_id": request_id,
                    "team_id": str(auth.team_id),
                    "api_key_id": str(auth.api_key_id),
                    "prompt_version_id": x_tomato_prompt_version_id,
                    "requested_model": payload.model,
                    "routing_policy": auth.default_policy,
                    "pii_redacted_count": pii_count,
                    "latency_ms": latency_ms,
                    "status_code": err.status_code,
                    "error_type": f"{err.provider}_error",
                    "redacted_prompt_preview": redacted_preview,
                }
            )
        )
        return _error_json(err.status_code, err.message, "upstream_provider_error", f"{err.provider}_{err.status_code}")

    async def _sse_generator(initial: str, rest: AsyncIterator[str]) -> AsyncIterator[str]:
        prompt_tokens = 0
        completion_tokens = 0
        total_tokens = 0
        status_code = 200
        error_type = None

        def _capture_usage(line: str) -> None:
            nonlocal prompt_tokens, completion_tokens, total_tokens
            if not line.startswith("data:"):
                return
            data_str = line.removeprefix("data:").strip()
            if data_str == "[DONE]":
                return
            try:
                obj = json.loads(data_str)
                u = obj.get("usage")
                if u:
                    prompt_tokens = int(u.get("prompt_tokens", prompt_tokens))
                    completion_tokens = int(u.get("completion_tokens", completion_tokens))
                    total_tokens = int(u.get("total_tokens", prompt_tokens + completion_tokens))
            except Exception:
                pass

        _capture_usage(initial)
        yield initial
        try:
            async for chunk in rest:
                _capture_usage(chunk)
                yield chunk
        except ProviderError as err:
            status_code = err.status_code
            error_type = f"{err.provider}_stream_error"
            err_payload = {
                "error": {
                    "message": err.message,
                    "type": "upstream_provider_error",
                    "code": f"{err.provider}_{err.status_code}",
                }
            }
            yield f"data: {json.dumps(err_payload)}\n\n"
            yield "data: [DONE]\n\n"
        finally:
            latency_ms = int((time.perf_counter() - started) * 1000)
            cost_inr = calculate_cost_inr(meta["model"], prompt_tokens, completion_tokens)
            asyncio.create_task(
                emit_trace(
                    {
                        "request_id": request_id,
                        "team_id": str(auth.team_id),
                        "api_key_id": str(auth.api_key_id),
                        "prompt_version_id": x_tomato_prompt_version_id,
                        "requested_model": payload.model,
                        "routed_model": meta["model"],
                        "provider": meta["provider"],
                        "routing_policy": auth.default_policy,
                        "prompt_tokens": prompt_tokens,
                        "completion_tokens": completion_tokens,
                        "total_tokens": total_tokens,
                        "cost_inr": float(cost_inr),
                        "latency_ms": latency_ms,
                        "ttft_ms": ttft_ms,
                        "cache_hit": False,
                        "fallback_used": meta["fallback_used"],
                        "fallback_from": meta["fallback_from"],
                        "pii_redacted_count": pii_count,
                        "status_code": status_code,
                        "error_type": error_type,
                        "redacted_prompt_preview": redacted_preview,
                    }
                )
            )

    return StreamingResponse(
        _sse_generator(first_chunk, stream_iter),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Tomato-Provider": meta["provider"],
            "X-Tomato-Fallback": str(meta["fallback_used"]).lower(),
            "X-Tomato-Request-Id": request_id,
        },
    )


@router.get("/health/breakers")
async def get_breaker_status():
    """Expose live circuit-breaker state for observability & MCP server."""
    return {"breakers": circuit_breaker.get_status()}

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
from typing import Any, AsyncIterator, Coroutine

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
from data_plane.prompts import PromptError, resolve_prompt
from data_plane.providers.base import ProviderError
from data_plane.routing.router import (
    circuit_breaker,
    execute_with_fallback,
    parse_chaos_header,
    resolve_candidates,
    stream_with_fallback,
)
from data_plane.routing.shadow import fire_shadow_request, pick_ab_variant
from data_plane.schemas import ChatCompletionRequest, ChatMessage
from data_plane.trace.producer import emit_trace
from shared_code.pricing_table import calculate_cost_inr

router = APIRouter(prefix="/v1", tags=["chat"])

# The event loop only holds weak references to tasks, so keep them until done.
_background_tasks: set[asyncio.Task] = set()


def _background(coro: Coroutine) -> None:
    task = asyncio.create_task(coro)
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)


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


def _usage(result: dict[str, Any]) -> tuple[int, int, int]:
    usage = result.get("usage") or {}
    prompt = int(usage.get("prompt_tokens", 0))
    completion = int(usage.get("completion_tokens", 0))
    return prompt, completion, int(usage.get("total_tokens", prompt + completion))


def _output_text(result: dict[str, Any]) -> str:
    return ((result.get("choices") or [{}])[0].get("message") or {}).get("content") or ""


def _as_sse(result: dict[str, Any]) -> list[str]:
    """Replay a finished completion as SSE (used when output had to be validated first)."""
    base = {k: result.get(k) for k in ("id", "created", "model")} | {"object": "chat.completion.chunk"}
    choice = (result.get("choices") or [{}])[0]
    message = choice.get("message") or {}
    delta = {"role": "assistant", "content": message.get("content")}
    if message.get("tool_calls"):
        delta["tool_calls"] = [{"index": i, **c} for i, c in enumerate(message["tool_calls"])]
    chunks = [
        base | {"choices": [{"index": 0, "delta": delta, "finish_reason": None}]},
        base | {"choices": [{"index": 0, "delta": {}, "finish_reason": choice.get("finish_reason", "stop")}],
                "usage": result.get("usage")},
    ]
    return [f"data: {json.dumps(c)}\n\n" for c in chunks] + ["data: [DONE]\n\n"]


@router.post("/chat/completions")
async def chat_completions(
    payload: ChatCompletionRequest,
    request: Request,
    auth: AuthContext = Depends(authenticate_request),
    x_tomato_chaos: str | None = Header(default=None, alias="X-Tomato-Chaos"),
    x_tomato_prompt_version_id: uuid.UUID | None = Header(default=None, alias="X-Tomato-Prompt-Version-Id"),
    x_tomato_shadow_model: str | None = Header(default=None, alias="X-Tomato-Shadow-Model"),
):
    started = time.perf_counter()
    request_id = f"req-{uuid.uuid4().hex[:20]}"
    team_id = str(auth.team_id)
    http_client = request.app.state.http_client
    chaos_fail = parse_chaos_header(x_tomato_chaos)

    trace: dict[str, Any] = {
        "request_id": request_id,
        "team_id": team_id,
        "api_key_id": str(auth.api_key_id),
        "prompt_version_id": str(x_tomato_prompt_version_id) if x_tomato_prompt_version_id else None,
        "requested_model": payload.model,
        "routing_policy": auth.default_policy,
    }

    def emit(status: int, **fields: Any) -> None:
        latency_ms = int((time.perf_counter() - started) * 1000)
        _background(emit_trace({**trace, "latency_ms": latency_ms, "status_code": status, **fields}))

    def fail(status: int, message: str, err_type: str, code: str, headers=None, **fields: Any) -> JSONResponse:
        emit(status, error_type=code, **fields)
        return _error_json(status, message, err_type, code, headers=headers)

    # 1. RPM rate limit (per API key)
    allowed, retry_after = await check_rate_limit(str(auth.api_key_id), auth.rpm_limit)
    if not allowed:
        return fail(
            429,
            f"Rate limit exceeded ({auth.rpm_limit} RPM). Retry after {retry_after}s.",
            "rate_limit_error",
            "rate_limit_exceeded",
            headers={"Retry-After": str(retry_after)},
        )

    # 2. Budget pre-flight check (per team)
    budget_ok, budget_reason = await check_budget(team_id, auth.budget_inr, auth.spent_inr, auth.token_budget)
    if not budget_ok:
        return fail(429, budget_reason or "Team budget exceeded.", "budget_error", "budget_exceeded")

    # 3. Render the promoted prompt version, if the caller asked for one
    if payload.prompt:
        try:
            version_id, text = await resolve_prompt(team_id, payload.prompt.name, payload.prompt.variables)
        except PromptError as exc:
            return fail(400, str(exc), "invalid_request_error", "invalid_prompt")
        trace["prompt_version_id"] = version_id
        role = "system" if payload.messages else "user"
        payload = payload.model_copy(
            update={"messages": [ChatMessage(role=role, content=text), *payload.messages], "prompt": None}
        )

    # 4. PII redaction (English + Hindi) BEFORE provider and logs
    safe_messages, pii_count = redact_messages(payload.messages)
    safe_req = payload.model_copy(update={"messages": safe_messages})
    trace["pii_redacted_count"] = pii_count
    trace["redacted_prompt_preview"] = _preview_text(safe_messages)

    # 5. Blocked topics
    topic_ok, matched_topic = check_blocked_topics(safe_messages, auth.blocked_topics)
    if not topic_ok:
        return fail(
            400,
            f"Request blocked by team content policy (topic: '{matched_topic}').",
            "policy_violation",
            "blocked_topic",
        )

    # 6. A/B split for requests that leave the model to us
    routes_by_policy = resolve_candidates(safe_req.model, auth.default_policy) == resolve_candidates(
        "auto", auth.default_policy
    )
    if routes_by_policy:
        variant = pick_ab_variant(auth.ab_config, request_id)
        if variant:
            safe_req = safe_req.model_copy(update={"model": variant})
            trace["ab_variant"] = variant

    # 7. Semantic cache. Skipped under chaos (it asks about live providers) and for
    # eval runs, whose latency and cost must come from the model.
    if not chaos_fail and not x_tomato_prompt_version_id:
        cached = await lookup_cache(team_id, safe_req, http_client)
        if cached is not None:
            emit(200, routed_model=cached.get("model"), provider="cache", cache_hit=True)
            return JSONResponse(content=cached, headers={"X-Tomato-Cache": "HIT", "X-Tomato-Request-Id": request_id})

    candidates = resolve_candidates(safe_req.model, auth.default_policy)

    # Shadow copy (header, else the team's setting) never delays the caller.
    shadow_model = x_tomato_shadow_model or auth.shadow_model
    if shadow_model:
        _background(
            fire_shadow_request(
                safe_req,
                shadow_model,
                http_client,
                on_complete=lambda s: emit_trace(
                    {
                        "request_id": f"{request_id}-shadow",
                        "team_id": team_id,
                        "api_key_id": str(auth.api_key_id),
                        "requested_model": shadow_model,
                        "routed_model": s["model"],
                        "provider": s["provider"],
                        "routing_policy": "shadow",
                        "prompt_tokens": s["prompt_tokens"],
                        "completion_tokens": s["completion_tokens"],
                        "total_tokens": s["prompt_tokens"] + s["completion_tokens"],
                        "cost_inr": s["cost_inr"],
                        "latency_ms": s["latency_ms"],
                        "shadow_model": shadow_model,
                        "status_code": s["status_code"],
                    }
                ),
            )
        )

    def upstream_failure(err: ProviderError) -> JSONResponse:
        emit(err.status_code, error_type=f"{err.provider}_error")
        return _error_json(err.status_code, err.message, "upstream_provider_error", f"{err.provider}_{err.status_code}")

    schema = extract_json_schema(safe_req.response_format)

    # 8A. Whole-response path. A JSON schema needs the full output, even for streams.
    if not safe_req.stream or schema:
        upstream_req = safe_req.model_copy(update={"stream": False})
        try:
            result, meta = await execute_with_fallback(
                upstream_req, candidates, http_client, chaos_fail_providers=chaos_fail
            )
        except ProviderError as err:
            return upstream_failure(err)

        prompt_tokens, completion_tokens, total_tokens = _usage(result)
        cost_inr = calculate_cost_inr(meta["model"], prompt_tokens, completion_tokens)

        # One repair retry. Both calls were billed, so usage is the sum of the two.
        schema_repaired = False
        schema_error = None
        if schema:
            valid, err_msg = validate_json_output(_output_text(result), schema)
            if not valid:
                repair_req = build_repair_request(upstream_req, _output_text(result), err_msg or "Invalid JSON", schema)
                try:
                    result, meta = await execute_with_fallback(
                        repair_req, candidates, http_client, chaos_fail_providers=chaos_fail, max_retries=0
                    )
                except ProviderError as err:
                    schema_error = f"repair call failed: {err.message[:200]}"
                else:
                    schema_repaired = True
                    p2, c2, t2 = _usage(result)
                    prompt_tokens, completion_tokens, total_tokens = (
                        prompt_tokens + p2, completion_tokens + c2, total_tokens + t2
                    )
                    cost_inr += calculate_cost_inr(meta["model"], p2, c2)
                    result["usage"] = {
                        "prompt_tokens": prompt_tokens,
                        "completion_tokens": completion_tokens,
                        "total_tokens": total_tokens,
                    }
                    valid, schema_error = validate_json_output(_output_text(result), schema)

        fields = {
            "routed_model": meta["model"],
            "provider": meta["provider"],
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": total_tokens,
            "cost_inr": float(cost_inr),
            "fallback_used": meta["fallback_used"],
            "fallback_from": meta["fallback_from"],
            "schema_repaired": schema_repaired,
        }
        if schema_error:
            return fail(
                422,
                f"Model output did not match the JSON schema after one repair: {schema_error}",
                "invalid_response_error",
                "schema_validation_failed",
                **fields,
            )

        emit(200, **fields)
        headers = {
            "X-Tomato-Cache": "MISS",
            "X-Tomato-Provider": meta["provider"],
            "X-Tomato-Fallback": str(meta["fallback_used"]).lower(),
            "X-Tomato-Request-Id": request_id,
        }
        if safe_req.stream:
            return StreamingResponse(iter(_as_sse(result)), media_type="text/event-stream", headers=headers)
        if not x_tomato_prompt_version_id:
            _background(store_cache(team_id, safe_req, result, http_client))
        return JSONResponse(content=result, headers=headers)

    # 8B. Streaming path (commits only after the first chunk succeeds)
    try:
        first_chunk, stream_iter, meta = await stream_with_fallback(
            safe_req, candidates, http_client, chaos_fail_providers=chaos_fail
        )
        ttft_ms = int((time.perf_counter() - started) * 1000)
    except ProviderError as err:
        return upstream_failure(err)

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
            emit(
                status_code,
                error_type=error_type,
                routed_model=meta["model"],
                provider=meta["provider"],
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                total_tokens=total_tokens,
                cost_inr=float(calculate_cost_inr(meta["model"], prompt_tokens, completion_tokens)),
                ttft_ms=ttft_ms,
                fallback_used=meta["fallback_used"],
                fallback_from=meta["fallback_from"],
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

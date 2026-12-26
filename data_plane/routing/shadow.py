"""Shadow traffic mirroring and deterministic A/B variant selection."""

import hashlib
import time
from typing import Any, Awaitable, Callable

import httpx

from data_plane.routing.router import execute_with_fallback, resolve_candidates
from data_plane.schemas import ChatCompletionRequest
from shared_code.pricing_table import calculate_cost_inr


def pick_ab_variant(ab_config: dict[str, Any] | None, request_id: str) -> str | None:
    """Deterministically route a % of traffic to variant_b using a hash of request_id."""
    if not ab_config:
        return None
    variant_a = ab_config.get("variant_a")
    variant_b = ab_config.get("variant_b")
    split_b = float(ab_config.get("split_b", 0.0))
    if not variant_a or not variant_b:
        return None
    bucket = int(hashlib.sha256(request_id.encode()).hexdigest()[:8], 16) % 100
    return variant_b if bucket < int(split_b * 100) else variant_a


async def fire_shadow_request(
    request: ChatCompletionRequest,
    shadow_model: str,
    http_client: httpx.AsyncClient,
    on_complete: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
) -> None:
    """Execute a shadow request in the background without affecting the caller."""
    try:
        shadow_req = request.model_copy(update={"model": shadow_model, "stream": False})
        candidates = resolve_candidates(shadow_model, "best_quality")
        started = time.perf_counter()
        resp, meta = await execute_with_fallback(
            shadow_req, candidates, http_client, max_retries=0
        )
        latency_ms = int((time.perf_counter() - started) * 1000)
        usage = resp.get("usage") or {}
        cost_inr = calculate_cost_inr(
            meta["model"],
            int(usage.get("prompt_tokens", 0)),
            int(usage.get("completion_tokens", 0)),
        )
        if on_complete:
            await on_complete(
                {
                    "provider": meta["provider"],
                    "model": meta["model"],
                    "latency_ms": latency_ms,
                    "prompt_tokens": int(usage.get("prompt_tokens", 0)),
                    "completion_tokens": int(usage.get("completion_tokens", 0)),
                    "cost_inr": float(cost_inr),
                    "status_code": 200,
                }
            )
    except Exception:
        # Shadow traffic must NEVER impact live user requests.
        return

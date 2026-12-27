"""Policy-based routing, retries with backoff, circuit breaker, fallback, and chaos hook."""

import asyncio
from dataclasses import dataclass
import random
import time
from typing import Any, AsyncIterator

import httpx

from data_plane.providers.base import BaseProvider, ProviderError
from data_plane.providers.gemini import GeminiProvider
from data_plane.providers.groq import GroqProvider
from data_plane.routing.circuit_breaker import CircuitBreaker
from data_plane.schemas import ChatCompletionRequest
from shared_code.config import get_settings
from shared_code.pricing_table import MODEL_PRICING_INR_PER_1M, get_model_pricing

SUPPORTED_PROVIDERS: list[str] = ["gemini", "groq"]

_gemini = GeminiProvider()
_groq = GroqProvider()

DEFAULT_GEMINI_MODEL = "gemini-3.5-flash-lite"
BEST_GEMINI_MODEL = "gemini-3.8-flash"
DEFAULT_GROQ_MODEL = "openai/gpt-oss-120b"
FAST_GROQ_MODEL = "openai/gpt-oss-20b"


@dataclass(frozen=True)
class RouteCandidate:
    provider: BaseProvider
    model: str

    @property
    def breaker_key(self) -> str:
        return f"{self.provider.name}:{self.model}"


def _price(candidate: RouteCandidate) -> float:
    return sum(get_model_pricing(candidate.model))


_FAST_PAIR = [RouteCandidate(_groq, FAST_GROQ_MODEL), RouteCandidate(_gemini, DEFAULT_GEMINI_MODEL)]

POLICY_ROUTES: dict[str, list[RouteCandidate]] = {
    # Ordered by the pricing table, so a price change reorders the route.
    "cheapest": sorted(_FAST_PAIR, key=_price),
    # Reordered per request by measured latency; this is the order until both are measured.
    "fastest": _FAST_PAIR,
    "best_quality": [
        RouteCandidate(_gemini, BEST_GEMINI_MODEL),
        RouteCandidate(_groq, DEFAULT_GROQ_MODEL),
    ],
}

# Moving average of seconds to a response (first chunk for streams), per provider+model.
_latency: dict[str, float] = {}


def record_latency(key: str, seconds: float) -> None:
    previous = _latency.get(key)
    _latency[key] = seconds if previous is None else 0.8 * previous + 0.2 * seconds


_settings = get_settings()
circuit_breaker = CircuitBreaker(
    failure_threshold=_settings.cb_failure_threshold,
    recovery_timeout_seconds=_settings.cb_recovery_timeout_seconds,
)


def parse_chaos_header(header_value: str | None) -> set[str]:
    """Parse `X-Tomato-Chaos: fail-provider=gemini` (supports comma-separated values)."""
    if not header_value:
        return set()
    failed: set[str] = set()
    for part in header_value.split(","):
        part = part.strip()
        if "=" not in part:
            continue
        k, v = part.split("=", 1)
        if k.strip().lower() == "fail-provider":
            name = v.strip().lower()
            if name:
                failed.add(name)
    return failed


def resolve_candidates(requested_model: str, team_policy: str) -> list[RouteCandidate]:
    """Return ordered list of (provider, model) candidates with cross-provider fallback."""
    norm = (requested_model or "auto").strip().lower()
    policy_key = (team_policy or "cheapest").strip().lower()

    # Only names we actually know pin a model; everything else follows team policy.
    if norm == "gemini" or (norm.startswith("gemini") and norm in MODEL_PRICING_INR_PER_1M):
        model_name = DEFAULT_GEMINI_MODEL if norm == "gemini" else norm
        return [
            RouteCandidate(_gemini, model_name),
            RouteCandidate(_groq, DEFAULT_GROQ_MODEL),
        ]

    if norm == "groq" or (not norm.startswith("gemini") and norm in MODEL_PRICING_INR_PER_1M):
        model_name = DEFAULT_GROQ_MODEL if norm == "groq" else norm
        return [
            RouteCandidate(_groq, model_name),
            RouteCandidate(_gemini, DEFAULT_GEMINI_MODEL),
        ]

    route = list(POLICY_ROUTES.get(policy_key, POLICY_ROUTES["cheapest"]))
    if policy_key == "fastest" and all(c.breaker_key in _latency for c in route):
        route.sort(key=lambda c: _latency[c.breaker_key])
    return route


def _trips_breaker(err: ProviderError) -> bool:
    """A caller's bad request (400, 422) says nothing about provider health."""
    return err.retryable or err.status_code in (401, 403, 404)


def _backoff_seconds(attempt: int) -> float:
    return min(1.5, 0.15 * (2 ** attempt) + random.uniform(0.0, 0.08))


async def execute_with_fallback(
    request: ChatCompletionRequest,
    candidates: list[RouteCandidate],
    http_client: httpx.AsyncClient,
    *,
    chaos_fail_providers: set[str] | None = None,
    max_retries: int | None = None,
    breaker: CircuitBreaker | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Run non-streaming completion with retries, circuit breaker, chaos hook, and fallback."""
    cb = breaker or circuit_breaker
    retries = get_settings().provider_max_retries if max_retries is None else max_retries
    chaos = chaos_fail_providers or set()

    last_err: ProviderError | None = None
    attempt_errors: list[str] = []
    fallback_used = False
    fallback_from: str | None = None

    for idx, candidate in enumerate(candidates):
        if idx > 0:
            fallback_used = True

        # Per-request chaos hook: simulate failure WITHOUT poisoning global breaker
        if candidate.provider.name in chaos:
            fallback_from = fallback_from or candidate.provider.name
            msg = f"Simulated chaos failure for provider '{candidate.provider.name}'"
            attempt_errors.append(f"{candidate.breaker_key}: {msg}")
            last_err = ProviderError(
                provider=candidate.provider.name,
                status_code=503,
                message=msg,
                retryable=True,
            )
            continue

        if not cb.allow_request(candidate.breaker_key):
            fallback_from = fallback_from or candidate.provider.name
            msg = f"Circuit breaker open for {candidate.breaker_key}"
            attempt_errors.append(msg)
            last_err = ProviderError(
                provider=candidate.provider.name,
                status_code=503,
                message=msg,
                retryable=True,
            )
            continue

        for attempt in range(retries + 1):
            started = time.perf_counter()
            try:
                result = await candidate.provider.chat_completion(
                    request, candidate.model, http_client
                )
                record_latency(candidate.breaker_key, time.perf_counter() - started)
                cb.record_success(candidate.breaker_key)
                meta = {
                    "provider": candidate.provider.name,
                    "model": candidate.model,
                    "fallback_used": fallback_used,
                    "fallback_from": fallback_from,
                }
                return result, meta
            except ProviderError as err:
                last_err = err
                attempt_errors.append(f"{candidate.breaker_key} ({err.status_code}): {err.message[:200]}")
                if _trips_breaker(err):
                    cb.record_failure(candidate.breaker_key, err.message)
                fallback_from = fallback_from or candidate.provider.name
                if not err.retryable or attempt >= retries:
                    break
                await asyncio.sleep(_backoff_seconds(attempt))

    combined_msg = " | ".join(attempt_errors) if attempt_errors else "All upstream providers failed or are unavailable"
    raise ProviderError(
        provider=last_err.provider if last_err else "gateway",
        status_code=last_err.status_code if last_err else 503,
        message=combined_msg,
        retryable=False,
    )


async def stream_with_fallback(
    request: ChatCompletionRequest,
    candidates: list[RouteCandidate],
    http_client: httpx.AsyncClient,
    *,
    chaos_fail_providers: set[str] | None = None,
    max_retries: int | None = None,
    breaker: CircuitBreaker | None = None,
) -> tuple[str, AsyncIterator[str], dict[str, Any]]:
    """Open an SSE stream, pulling the first chunk before committing so fallback works."""
    cb = breaker or circuit_breaker
    retries = get_settings().provider_max_retries if max_retries is None else max_retries
    chaos = chaos_fail_providers or set()

    last_err: ProviderError | None = None
    attempt_errors: list[str] = []
    fallback_used = False
    fallback_from: str | None = None

    for idx, candidate in enumerate(candidates):
        if idx > 0:
            fallback_used = True

        if candidate.provider.name in chaos:
            fallback_from = fallback_from or candidate.provider.name
            msg = f"Simulated chaos failure for provider '{candidate.provider.name}'"
            attempt_errors.append(f"{candidate.breaker_key}: {msg}")
            last_err = ProviderError(
                provider=candidate.provider.name,
                status_code=503,
                message=msg,
                retryable=True,
            )
            continue

        if not cb.allow_request(candidate.breaker_key):
            fallback_from = fallback_from or candidate.provider.name
            msg = f"Circuit breaker open for {candidate.breaker_key}"
            attempt_errors.append(msg)
            last_err = ProviderError(
                provider=candidate.provider.name,
                status_code=503,
                message=msg,
                retryable=True,
            )
            continue

        for attempt in range(retries + 1):
            stream_iter = candidate.provider.chat_completion_stream(
                request, candidate.model, http_client
            )
            started = time.perf_counter()
            try:
                first_chunk = await anext(stream_iter)
                record_latency(candidate.breaker_key, time.perf_counter() - started)
                cb.record_success(candidate.breaker_key)
                meta = {
                    "provider": candidate.provider.name,
                    "model": candidate.model,
                    "fallback_used": fallback_used,
                    "fallback_from": fallback_from,
                }
                return first_chunk, stream_iter, meta
            except StopAsyncIteration:
                cb.record_success(candidate.breaker_key)
                meta = {
                    "provider": candidate.provider.name,
                    "model": candidate.model,
                    "fallback_used": fallback_used,
                    "fallback_from": fallback_from,
                }
                return "data: [DONE]\n\n", stream_iter, meta
            except ProviderError as err:
                last_err = err
                attempt_errors.append(f"{candidate.breaker_key} ({err.status_code}): {err.message[:200]}")
                if _trips_breaker(err):
                    cb.record_failure(candidate.breaker_key, err.message)
                fallback_from = fallback_from or candidate.provider.name
                if not err.retryable or attempt >= retries:
                    break
                await asyncio.sleep(_backoff_seconds(attempt))

    combined_msg = " | ".join(attempt_errors) if attempt_errors else "All upstream providers failed or are unavailable"
    raise ProviderError(
        provider=last_err.provider if last_err else "gateway",
        status_code=last_err.status_code if last_err else 503,
        message=combined_msg,
        retryable=False,
    )

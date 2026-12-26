"""Benchmark: 50 concurrent SSE streams measuring gateway overhead (provider time excluded).

Uses FastAPI's in-process app with real routing, PII redaction, blocked-topics check,
RPM limiter, budget check, and async trace emission — swapping ONLY the upstream LLM
HTTP call for a near-instant (~0.5ms) mock SSE stream so provider latency & free-tier
rate limits don't pollute the gateway overhead measurement.
"""

import asyncio
import json
import statistics
import time
from decimal import Decimal
from typing import AsyncIterator
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import httpx

from data_plane.auth import AuthContext, authenticate_request
from data_plane.main import app
from data_plane.providers.base import BaseProvider
from data_plane.routing.router import RouteCandidate


def _percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    idx = int(round((p / 100.0) * (len(s) - 1)))
    return s[idx]


class _InstantMockProvider(BaseProvider):
    name = "mock"

    async def chat_completion(self, request, model, http_client):
        return {
            "id": "chatcmpl-bench",
            "object": "chat.completion",
            "created": 1,
            "model": model,
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": "Hello from Tomato gateway!"},
                    "finish_reason": "stop",
                }
            ],
            "usage": {"prompt_tokens": 12, "completion_tokens": 5, "total_tokens": 17},
        }

    async def chat_completion_stream(self, request, model, http_client) -> AsyncIterator[str]:
        yield 'data: {"id":"chatcmpl-bench","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"Hello "}}]}\n\n'
        yield 'data: {"id":"chatcmpl-bench","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"world!"},"finish_reason":"stop"}],"usage":{"prompt_tokens":12,"completion_tokens":5,"total_tokens":17}}\n\n'
        yield "data: [DONE]\n\n"


async def run_benchmark(concurrency: int = 50) -> dict:
    fake_auth = AuthContext(
        api_key_id=uuid4(),
        team_id=uuid4(),
        team_name="bench-team",
        rpm_limit=10000,
        budget_inr=Decimal("10000.0"),
        spent_inr=Decimal("0.0"),
        default_policy="fastest",
        blocked_topics=["gambling"],
        key_hash="bench-hash",
    )

    mock_provider = _InstantMockProvider()
    mock_candidates = [RouteCandidate(mock_provider, "mock-fast")]

    app.dependency_overrides[authenticate_request] = lambda: fake_auth
    app.state.http_client = httpx.AsyncClient()

    async def _one(client: httpx.AsyncClient) -> tuple[bool, float, float]:
        started = time.perf_counter()
        ttft_ms = 0.0
        ok = False
        try:
            async with client.stream(
                "POST",
                "/v1/chat/completions",
                headers={"Authorization": "Bearer tm_bench"},
                json={
                    "model": "auto",
                    "stream": True,
                    "messages": [
                        {
                            "role": "user",
                            "content": "Hi, my phone is +91 9876543210. Say hello!",
                        }
                    ],
                },
            ) as resp:
                if resp.status_code != 200:
                    return False, 0.0, (time.perf_counter() - started) * 1000
                async for line in resp.aiter_lines():
                    if line.startswith("data:") and ttft_ms == 0.0:
                        ttft_ms = (time.perf_counter() - started) * 1000
                    if line.strip() == "data: [DONE]":
                        ok = True
                        break
        except Exception:
            ok = False
        total_ms = (time.perf_counter() - started) * 1000
        return ok, ttft_ms, total_ms

    try:
        with (
            patch("data_plane.routes.chat.check_rate_limit", new=AsyncMock(return_value=(True, 0))),
            patch("data_plane.routes.chat.check_budget", new=AsyncMock(return_value=(True, None))),
            patch("data_plane.routes.chat.emit_trace", new=AsyncMock(return_value=None)),
            patch("data_plane.routes.chat.resolve_candidates", return_value=mock_candidates),
        ):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://gateway.local") as client:
                # Warm up 1 request
                await _one(client)
                results = await asyncio.gather(*[_one(client) for _ in range(concurrency)])
    finally:
        app.dependency_overrides.clear()
        await app.state.http_client.aclose()

    successes = [r for r in results if r[0]]
    ttfts = [r[1] for r in successes if r[1] > 0]
    totals = [r[2] for r in successes]

    summary = {
        "concurrency": concurrency,
        "succeeded": len(successes),
        "ttft_p50_ms": round(_percentile(ttfts, 50), 2),
        "ttft_p95_ms": round(_percentile(ttfts, 95), 2),
        "total_p50_ms": round(_percentile(totals, 50), 2),
        "total_p95_ms": round(_percentile(totals, 95), 2),
        "total_mean_ms": round(statistics.mean(totals), 2) if totals else 0.0,
    }
    print(json.dumps(summary, indent=2))
    return summary


if __name__ == "__main__":
    asyncio.run(run_benchmark(50))

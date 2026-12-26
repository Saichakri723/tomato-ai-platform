"""Load test script: 50 concurrent SSE streams measuring gateway latency p50/p95."""

import asyncio
import os
import statistics
import time

import httpx


def _percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    sorted_v = sorted(values)
    idx = int(round((p / 100.0) * (len(sorted_v) - 1)))
    return sorted_v[idx]


async def _single_stream(client: httpx.AsyncClient, url: str, api_key: str) -> tuple[bool, float, float, str]:
    started = time.perf_counter()
    ttft_ms = 0.0
    ok = False
    err_detail = ""
    try:
        async with client.stream(
            "POST",
            url,
            headers={"Authorization": f"Bearer {api_key}"},
            json={
                "model": "auto",
                "stream": True,
                "messages": [{"role": "user", "content": "Say hello in 5 words."}],
            },
        ) as resp:
            if resp.status_code != 200:
                body = (await resp.aread()).decode("utf-8", errors="replace")[:200]
                return False, 0.0, (time.perf_counter() - started) * 1000, f"HTTP {resp.status_code}: {body}"
            async for line in resp.aiter_lines():
                if line.startswith("data:") and ttft_ms == 0.0:
                    ttft_ms = (time.perf_counter() - started) * 1000
                if line.strip() == "data: [DONE]":
                    ok = True
                    break
    except Exception as exc:
        ok = False
        err_detail = str(exc)[:200]
    total_ms = (time.perf_counter() - started) * 1000
    return ok, ttft_ms, total_ms, err_detail


async def run_load_test(concurrency: int = 50) -> None:
    base_url = os.getenv("GATEWAY_BASE_URL", "http://localhost:8000").rstrip("/")
    api_key = os.getenv("LOAD_TEST_API_KEY", "")
    if not api_key:
        print("Set LOAD_TEST_API_KEY to run the 50-concurrent-streams load test.")
        return

    url = f"{base_url}/v1/chat/completions"
    limits = httpx.Limits(max_connections=concurrency * 2, max_keepalive_connections=concurrency)
    async with httpx.AsyncClient(timeout=60.0, limits=limits) as client:
        tasks = [_single_stream(client, url, api_key) for _ in range(concurrency)]
        results = await asyncio.gather(*tasks)

    successes = [r for r in results if r[0]]
    failures = [r for r in results if not r[0]]
    ttfts = [r[1] for r in successes if r[1] > 0]
    totals = [r[2] for r in successes]

    print(f"Concurrency : {concurrency}")
    print(f"Succeeded   : {len(successes)} / {concurrency}")
    if failures:
        sample = next((f[3] for f in failures if f[3]), "unknown error")
        print(f"Sample err  : {sample}")
    if ttfts:
        print(f"TTFT p50    : {_percentile(ttfts, 50):.2f} ms")
        print(f"TTFT p95    : {_percentile(ttfts, 95):.2f} ms")
    if totals:
        print(f"Total p50   : {_percentile(totals, 50):.2f} ms")
        print(f"Total p95   : {_percentile(totals, 95):.2f} ms")
        print(f"Total mean  : {statistics.mean(totals):.2f} ms")


if __name__ == "__main__":
    asyncio.run(run_load_test(int(os.getenv("CONCURRENCY", "50"))))

"""50 concurrent SSE streams through the real gateway, against a mock provider.

Auth, rate limit, budget, PII, blocked topics, routing and trace emission all run
for real against Redis and Postgres; only the LLM is mocked (fixed timing). Each
round also calls the mock directly, so overhead = through gateway - direct.

    docker compose up -d
    python -m tests.benchmark_overhead
"""

import asyncio
import json
import os
import subprocess
import sys
import time

import httpx

MOCK = "http://127.0.0.1:9100"
GATEWAY = "http://127.0.0.1:9101"
CONCURRENCY = 50
ROUNDS = 6


def _percentile(values: list[float], p: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(round(p / 100 * (len(ordered) - 1))))]


def _serve(target: str, port: int, workers: int, env: dict) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, "-m", "uvicorn", target, "--port", str(port), "--workers", str(workers),
         "--log-level", "warning", "--no-access-log"],
        env=env,
    )


async def _wait(client: httpx.AsyncClient, url: str) -> None:
    for _ in range(100):
        try:
            await client.get(url)
            return
        except httpx.TransportError:
            await asyncio.sleep(0.1)
    raise RuntimeError(f"{url} did not start")


async def _stream(client: httpx.AsyncClient, url: str, key: str) -> tuple[float, float]:
    body = {"model": "auto", "stream": True,
            "messages": [{"role": "user", "content": "My phone is +91 9876543210. Say hello."}]}
    started = time.perf_counter()
    ttft = 0.0
    async with client.stream("POST", url, json=body, headers={"Authorization": f"Bearer {key}"}) as resp:
        resp.raise_for_status()
        async for line in resp.aiter_lines():
            if line.startswith("data:") and not ttft:
                ttft = (time.perf_counter() - started) * 1000
    return ttft, (time.perf_counter() - started) * 1000


async def main() -> None:
    env = os.environ | {"GROQ_API_BASE": f"{MOCK}/openai/v1", "GROQ_API_KEY": "mock", "EVAL_HOOKS_ENABLED": "true"}
    servers = [
        _serve("tests.mock_provider:app", 9100, 1, env),
        _serve("data_plane.main:app", 9101, int(os.getenv("WEB_CONCURRENCY", "2")), env),
    ]
    limits = httpx.Limits(max_connections=200, max_keepalive_connections=200)
    try:
        async with httpx.AsyncClient(timeout=30.0, limits=limits) as client:
            await _wait(client, f"{MOCK}/docs")
            await _wait(client, f"{GATEWAY}/health")
            team = await client.post(f"{GATEWAY}/api/eval/team", json={"rpm": 100000, "blocked_topics": ["gambling"]})
            key = team.json()["api_key"]
            urls = {"direct": f"{MOCK}/openai/v1/chat/completions", "gateway": f"{GATEWAY}/v1/chat/completions"}
            samples = {name: [] for name in urls}
            for round_number in range(ROUNDS):
                for name, url in urls.items():
                    batch = await asyncio.gather(*[_stream(client, url, key) for _ in range(CONCURRENCY)])
                    if round_number:  # first round warms up connections
                        samples[name] += batch

        report = {"concurrency": CONCURRENCY, "streams": len(samples["gateway"])}
        for index, metric in enumerate(("ttft", "total")):
            for p in (50, 95):
                direct = _percentile([s[index] for s in samples["direct"]], p)
                through = _percentile([s[index] for s in samples["gateway"]], p)
                report[f"{metric}_p{p}_ms"] = {
                    "direct": round(direct, 1), "gateway": round(through, 1), "overhead": round(through - direct, 1)
                }
        print(json.dumps(report, indent=2))
    finally:
        for server in servers:
            server.terminate()


if __name__ == "__main__":
    asyncio.run(main())

"""Background eval runner comparing prompt versions across models via the gateway.

Runs against `POST /v1/chat/completions` (so eval runs are traced & accounted like real traffic),
scores accuracy, latency, and INR cost per case, and stores summary comparisons in Postgres.
"""

import asyncio
import json
import re
import time
from decimal import Decimal
from typing import Any
from uuid import UUID

import httpx

from control_plane.routes.api_keys import generate_api_key
from data_plane.prompts import render_template
from shared_code.config import get_settings
from shared_code.db_connection import (
    close_pg_pool,
    close_redis,
    get_pg_conn,
    get_redis,
    init_pg_pool,
    init_redis,
)
from shared_code.pricing_table import calculate_cost_inr


def _score_accuracy(output: str, expected: str) -> float:
    """1.0 when the expected phrase appears and isn't negated, else 0.0."""
    out = " ".join(re.findall(r"\w+", (output or "").lower()))
    exp = " ".join(re.findall(r"\w+", (expected or "").lower()))
    if not exp:
        return 1.0 if out else 0.0
    for match in re.finditer(rf"\b{re.escape(exp)}\b", out):
        if not out[: match.start()].endswith("not "):
            return 1.0
    return 0.0


async def _ask_gateway(client: httpx.AsyncClient, url: str, headers: dict, body: dict) -> tuple[dict, int]:
    """Call the gateway, waiting out 429s. Latency covers the successful attempt only."""
    for attempt in range(4):
        started = time.perf_counter()
        resp = await client.post(url, headers=headers, json=body)
        latency_ms = int((time.perf_counter() - started) * 1000)
        if resp.status_code != 429 or attempt == 3:
            break
        await asyncio.sleep(min(float(resp.headers.get("retry-after", 20)), 60.0))
    if resp.status_code >= 400:
        raise RuntimeError(f"HTTP {resp.status_code}: {resp.text[:200]}")
    # An answer from the fallback model would be scored against the wrong model.
    if resp.headers.get("x-tomato-fallback") == "true":
        raise RuntimeError(f"{body['model']} unavailable; gateway answered with another model")
    return resp.json(), latency_ms


async def run_eval_job(
    run_id: UUID,
    gateway_api_key: str,
) -> dict[str, Any]:
    """Execute a single eval run comparing all configured (prompt_version, model) pairs."""
    settings = get_settings()
    gateway_url = f"{settings.gateway_base_url.rstrip('/')}/v1/chat/completions"

    async with get_pg_conn() as conn:
        run_row = await conn.fetchrow("SELECT * FROM eval_runs WHERE id = $1", run_id)
        if run_row is None:
            raise ValueError(f"Eval run {run_id} not found")

        dataset_row = await conn.fetchrow(
            "SELECT * FROM eval_datasets WHERE id = $1", run_row["dataset_id"]
        )
        if dataset_row is None:
            raise ValueError(f"Dataset {run_row['dataset_id']} not found")

        prompt_version_ids = (
            json.loads(run_row["prompt_version_ids"])
            if isinstance(run_row["prompt_version_ids"], str)
            else run_row["prompt_version_ids"]
        )
        models = (
            json.loads(run_row["models"])
            if isinstance(run_row["models"], str)
            else run_row["models"]
        )
        cases = (
            json.loads(dataset_row["cases"])
            if isinstance(dataset_row["cases"], str)
            else dataset_row["cases"]
        )

        version_rows = await conn.fetch(
            "SELECT id, version, template FROM prompt_versions WHERE id = ANY($1::uuid[])",
            [UUID(str(x)) for x in prompt_version_ids],
        )
        await conn.execute(
            "UPDATE eval_runs SET status = 'running' WHERE id = $1", run_id
        )

    summary_buckets: dict[str, dict[str, Any]] = {}
    headers = {"Authorization": f"Bearer {gateway_api_key}"}

    async with httpx.AsyncClient(timeout=60.0) as client:
        for vrow in version_rows:
            vid = str(vrow["id"])
            vlabel = f"v{vrow['version']}"
            template = vrow["template"]

            for model in models:
                bucket_key = f"{vlabel}|{model}"
                accuracies: list[float] = []
                latencies: list[int] = []
                total_cost = Decimal("0")
                errors = 0

                for idx, case in enumerate(cases):
                    variables = case.get("input", {})
                    expected = case.get("expected", "")
                    user_prompt = (
                        render_template(template, variables)
                        if isinstance(variables, dict)
                        else render_template(template, {"input": variables})
                    )

                    output_text = ""
                    err_text = None
                    cost = Decimal("0")
                    accuracy = 0.0
                    latency_ms = 0
                    try:
                        data, latency_ms = await _ask_gateway(
                            client,
                            gateway_url,
                            {**headers, "X-Tomato-Prompt-Version-Id": vid},
                            {"model": model, "messages": [{"role": "user", "content": user_prompt}], "temperature": 0.0},
                        )
                        output_text = ((data.get("choices") or [{}])[0].get("message") or {}).get("content") or ""
                        usage = data.get("usage") or {}
                        cost = calculate_cost_inr(
                            model, int(usage.get("prompt_tokens", 0)), int(usage.get("completion_tokens", 0))
                        )
                        accuracy = _score_accuracy(output_text, expected)
                        accuracies.append(accuracy)
                        latencies.append(latency_ms)
                        total_cost += cost
                    except Exception as exc:
                        err_text = str(exc)[:200] or type(exc).__name__
                        errors += 1

                    async with get_pg_conn() as conn:
                        await conn.execute(
                            """
                            INSERT INTO eval_results (
                                run_id, case_index, prompt_version_id, model,
                                output, accuracy_score, latency_ms, cost_inr, error
                            )
                            VALUES ($1, $2, $3::uuid, $4, $5, $6, $7, $8, $9)
                            """,
                            run_id,
                            idx,
                            vid,
                            model,
                            output_text,
                            accuracy,
                            latency_ms,
                            cost,
                            err_text,
                        )

                avg_acc = round(sum(accuracies) / len(accuracies), 4) if accuracies else 0.0
                avg_lat = round(sum(latencies) / len(latencies), 2) if latencies else 0.0
                summary_buckets[bucket_key] = {
                    "prompt_version": vlabel,
                    "prompt_version_id": vid,
                    "model": model,
                    "cases": len(cases),
                    "errors": errors,
                    "avg_accuracy": avg_acc,
                    "avg_latency_ms": avg_lat,
                    "total_cost_inr": float(total_cost),
                }

    async with get_pg_conn() as conn:
        await conn.execute(
            """
            UPDATE eval_runs
            SET status = 'completed', summary = $1::jsonb, completed_at = NOW()
            WHERE id = $2
            """,
            json.dumps(summary_buckets),
            run_id,
        )

    return summary_buckets


async def _run_with_temporary_key(run_id: UUID) -> None:
    """Issue a short-lived key for the dataset's team, so the run bills that team."""
    raw_key, key_hash, key_prefix = generate_api_key()
    async with get_pg_conn() as conn:
        key_id = await conn.fetchval(
            """
            INSERT INTO api_keys (team_id, name, key_hash, key_prefix, rpm_limit)
            SELECT d.team_id, 'eval-runner', $2, $3, 120
            FROM eval_runs r JOIN eval_datasets d ON d.id = r.dataset_id
            WHERE r.id = $1
            RETURNING id
            """,
            run_id,
            key_hash,
            key_prefix,
        )
    try:
        await run_eval_job(run_id, raw_key)
    finally:
        async with get_pg_conn() as conn:
            await conn.execute("UPDATE api_keys SET is_active = FALSE WHERE id = $1", key_id)
        await get_redis().delete(f"api_key:{key_hash}")


async def run_pending_evals() -> None:
    """Background loop: claim queued runs one at a time. Needs Postgres and Redis pools."""
    try:
        async with get_pg_conn() as conn:  # runs cut off by a restart would stay "running" forever
            await conn.execute(
                "UPDATE eval_runs SET status = 'failed', completed_at = NOW(), "
                "summary = '{\"error\": \"interrupted by a restart\"}'::jsonb WHERE status = 'running'"
            )
    except Exception as exc:
        print(f"[eval_runner] Cleanup skipped: {exc}")
    while True:
        run_id = None
        try:
            async with get_pg_conn() as conn:
                run_id = await conn.fetchval(
                    """
                    UPDATE eval_runs SET status = 'running' WHERE id = (
                        SELECT id FROM eval_runs WHERE status = 'pending'
                        ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED
                    ) RETURNING id
                    """
                )
            if run_id is None:
                await asyncio.sleep(5.0)
                continue
            print(f"[eval_runner] Running eval {run_id}")
            await _run_with_temporary_key(run_id)
            print(f"[eval_runner] Finished eval {run_id}")
        except Exception as exc:
            print(f"[eval_runner] {type(exc).__name__}: {exc}")
            if run_id is not None:
                async with get_pg_conn() as conn:
                    await conn.execute(
                        "UPDATE eval_runs SET status = 'failed', summary = $2::jsonb, completed_at = NOW() WHERE id = $1",
                        run_id,
                        json.dumps({"error": str(exc)[:300]}),
                    )
            await asyncio.sleep(5.0)


async def main() -> None:
    await init_pg_pool()
    await init_redis()
    try:
        await run_pending_evals()
    finally:
        await close_redis()
        await close_pg_pool()


if __name__ == "__main__":
    asyncio.run(main())

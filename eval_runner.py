"""Background eval runner comparing prompt versions across models via the gateway.

Runs against `POST /v1/chat/completions` (so eval runs are traced & accounted like real traffic),
scores accuracy, latency, and INR cost per case, and stores summary comparisons in Postgres.
"""

import asyncio
import json
import time
from decimal import Decimal
from typing import Any
from uuid import UUID

import httpx

from shared_code.config import get_settings
from shared_code.db_connection import (
    close_pg_pool,
    get_pg_conn,
    init_pg_pool,
)
from shared_code.pricing_table import calculate_cost_inr


def _render_template(template: str, variables: dict[str, Any]) -> str:
    rendered = template
    for k, v in variables.items():
        rendered = rendered.replace(f"{{{{{k}}}}}", str(v))
    return rendered


def _score_accuracy(output: str, expected: str) -> float:
    """Simple normalized exact/substring/token-overlap scorer (0.0 to 1.0)."""
    out = (output or "").strip().lower()
    exp = (expected or "").strip().lower()
    if not exp:
        return 1.0 if out else 0.0
    if exp in out:
        return 1.0
    exp_tokens = set(exp.split())
    out_tokens = set(out.split())
    if not exp_tokens:
        return 0.0
    return round(len(exp_tokens & out_tokens) / len(exp_tokens), 4)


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
                        _render_template(template, variables)
                        if isinstance(variables, dict)
                        else _render_template(template, {"input": variables})
                    )

                    started = time.perf_counter()
                    output_text = ""
                    err_text = None
                    cost = Decimal("0")
                    accuracy = 0.0
                    try:
                        resp = await client.post(
                            gateway_url,
                            headers={**headers, "X-Tomato-Prompt-Version-Id": vid},
                            json={
                                "model": model,
                                "messages": [{"role": "user", "content": user_prompt}],
                                "temperature": 0.0,
                            },
                        )
                        latency_ms = int((time.perf_counter() - started) * 1000)
                        if resp.status_code >= 400:
                            err_text = f"HTTP {resp.status_code}: {resp.text[:200]}"
                            errors += 1
                        else:
                            data = resp.json()
                            output_text = (
                                ((data.get("choices") or [{}])[0].get("message") or {}).get("content")
                                or ""
                            )
                            usage = data.get("usage") or {}
                            cost = calculate_cost_inr(
                                model,
                                int(usage.get("prompt_tokens", 0)),
                                int(usage.get("completion_tokens", 0)),
                            )
                            accuracy = _score_accuracy(output_text, expected)
                            accuracies.append(accuracy)
                            latencies.append(latency_ms)
                            total_cost += cost
                    except Exception as exc:
                        latency_ms = int((time.perf_counter() - started) * 1000)
                        err_text = str(exc)[:200]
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


async def main() -> None:
    """CLI entrypoint: poll for pending eval_runs (uses EVAL_GATEWAY_API_KEY env var)."""
    import os

    gateway_key = os.getenv("EVAL_GATEWAY_API_KEY", "")
    if not gateway_key:
        print("[eval_runner] Set EVAL_GATEWAY_API_KEY to run pending eval jobs.")
        return

    await init_pg_pool()
    try:
        while True:
            async with get_pg_conn() as conn:
                row = await conn.fetchrow(
                    "SELECT id FROM eval_runs WHERE status = 'pending' ORDER BY created_at ASC LIMIT 1"
                )
            if row:
                print(f"[eval_runner] Running eval job {row['id']}...")
                summary = await run_eval_job(row["id"], gateway_key)
                print(f"[eval_runner] Completed {row['id']}: {json.dumps(summary)}")
            else:
                await asyncio.sleep(5.0)
    finally:
        await close_pg_pool()


if __name__ == "__main__":
    asyncio.run(main())

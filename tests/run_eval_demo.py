"""End-to-end eval demo: creates prompt v1 vs v2, runs eval across Gemini & Groq, promotes winner."""

import asyncio
import json
import os
from pathlib import Path
from uuid import UUID

import httpx

from eval_runner import run_eval_job
from shared_code.config import get_settings
from shared_code.db_connection import close_pg_pool, get_pg_conn, init_pg_pool


async def main() -> None:
    settings = get_settings()
    cp_base = settings.control_plane_base_url.rstrip("/")
    dataset_path = Path(__file__).parent / "eval_dataset_refund.json"
    cases = json.loads(dataset_path.read_text(encoding="utf-8"))

    async with httpx.AsyncClient(timeout=30.0, headers={"Authorization": f"Bearer {settings.admin_api_key}"}) as client:
        # 1. Create a team + API key for the eval run
        team_resp = await client.post(
            f"{cp_base}/api/teams",
            json={"name": "eval-demo-team", "budget_inr": 200.0, "default_policy": "cheapest"},
        )
        team_resp.raise_for_status()
        team_id = team_resp.json()["id"]

        key_resp = await client.post(
            f"{cp_base}/api/keys",
            json={"team_id": team_id, "name": "eval-demo-key", "rpm_limit": 120},
        )
        key_resp.raise_for_status()
        api_key = key_resp.json()["api_key"]

        # 2. Create prompt with v1 and v2
        p_resp = await client.post(
            f"{cp_base}/api/prompts",
            json={"team_id": team_id, "name": "refund-triage", "description": "Refund eligibility classifier"},
        )
        p_resp.raise_for_status()
        prompt_id = p_resp.json()["id"]

        v1_resp = await client.post(
            f"{cp_base}/api/prompts/{prompt_id}/versions",
            json={
                "template": "Order {{order_id}} status={{status}} reason={{reason}}. Classify refund status.",
                "required_variables": ["order_id", "status", "reason"],
                "notes": "Baseline terse prompt",
            },
        )
        v1_resp.raise_for_status()
        v1_id = v1_resp.json()["id"]

        v2_resp = await client.post(
            f"{cp_base}/api/prompts/{prompt_id}/versions",
            json={
                "template": (
                    "You are Tomato refund triage. Order {{order_id}} has status='{{status}}' "
                    "and reason='{{reason}}'. Respond with one short phrase: "
                    "'eligible' if delivered, 'already refunded' if refunded, or 'not eligible' otherwise."
                ),
                "required_variables": ["order_id", "status", "reason"],
                "notes": "Explicit decision rules",
            },
        )
        v2_resp.raise_for_status()
        v2_id = v2_resp.json()["id"]

    # 3. Create dataset + eval run in Postgres and execute through the gateway
    await init_pg_pool()
    try:
        models = [
            os.getenv("EVAL_MODEL_A", "gemini-3.5-flash-lite"),
            os.getenv("EVAL_MODEL_B", "openai/gpt-oss-20b"),
        ]
        async with get_pg_conn() as conn:
            dataset_id = await conn.fetchval(
                "INSERT INTO eval_datasets (team_id, name, cases) VALUES ($1::uuid, $2, $3::jsonb) RETURNING id",
                team_id,
                "refund-triage-eval",
                json.dumps(cases),
            )
            run_id = await conn.fetchval(
                """
                INSERT INTO eval_runs (dataset_id, status, prompt_version_ids, models)
                VALUES ($1, 'pending', $2::jsonb, $3::jsonb)
                RETURNING id
                """,
                dataset_id,
                json.dumps([v1_id, v2_id]),
                json.dumps(models),
            )

        summary = await run_eval_job(UUID(str(run_id)), api_key)
        print("\nEval Run Summary (v1 vs v2 x 2 models):")
        print(json.dumps(summary, indent=2))

        # 4. Promote v2 without redeploy
        async with httpx.AsyncClient(timeout=15.0, headers={"Authorization": f"Bearer {settings.admin_api_key}"}) as client:
            prom = await client.post(f"{cp_base}/api/prompts/{prompt_id}/promote/{v2_id}")
            prom.raise_for_status()
            print(f"\nPromoted prompt version v2 ({v2_id}) as active with zero deploy!")
    finally:
        await close_pg_pool()


if __name__ == "__main__":
    asyncio.run(main())

"""End-to-end eval demo: creates prompt v1 vs v2, runs eval across Gemini & Groq, promotes winner."""

import asyncio
import json
from pathlib import Path

import httpx

from shared_code.config import get_settings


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

        # 3. Queue the run; the trace worker executes it in the background
        d_resp = await client.post(
            f"{cp_base}/api/evals/datasets",
            json={"team_id": team_id, "name": "refund-triage-eval", "cases": cases},
        )
        d_resp.raise_for_status()
        r_resp = await client.post(
            f"{cp_base}/api/evals/runs",
            json={"dataset_id": d_resp.json()["id"], "prompt_version_ids": [v1_id, v2_id]},
        )
        r_resp.raise_for_status()
        run_id = r_resp.json()["id"]

        run = r_resp.json()
        for _ in range(120):
            run = (await client.get(f"{cp_base}/api/evals/runs/{run_id}")).json()
            if run["status"] in ("completed", "failed"):
                break
            await asyncio.sleep(5)
        print("\nEval run", run["status"], "(v1 vs v2 x 2 models):")
        print(json.dumps(run["summary"], indent=2))

        # 4. Promote v2 without a redeploy
        prom = await client.post(f"{cp_base}/api/prompts/{prompt_id}/promote/{v2_id}")
        prom.raise_for_status()
        print(f"\nPromoted v2 ({v2_id}) with zero deploy")


if __name__ == "__main__":
    asyncio.run(main())

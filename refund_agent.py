"""Reference refund-resolution agent that routes all LLM calls through the gateway.

Talks EXCLUSIVELY to the Tomato AI Gateway (`POST /v1/chat/completions`) using
its own team API key and executes real tool calls against the mock `orders` table
in Postgres. All requests, tool calls, redactions, fallbacks, and costs appear
automatically on the observability dashboard.
"""

import asyncio
import json
import os
from datetime import datetime, timezone
from typing import Any

import httpx

from shared_code.config import get_settings
from shared_code.db_connection import close_pg_pool, get_pg_conn, init_pg_pool

SEED_ORDERS = [
    ("ORD-101", "Aarav Sharma", "+91 9876543210", "aarav@example.com", "Wireless Earbuds", 2499.00, "delivered"),
    ("ORD-102", "Priya Nair", "+91 9123456789", "priya@example.com", "Running Shoes", 3299.00, "delivered"),
    ("ORD-103", "Rohan Verma", "9988776655", "rohan@example.com", "Mechanical Keyboard", 4999.00, "pending"),
    ("ORD-104", "Sneha Patel", "9811223344", "sneha@example.com", "Coffee Maker", 1899.00, "refunded"),
]

SYSTEM_PROMPT = (
    "You are Tomato's helpful refund-resolution agent. "
    "Always look up the order, check eligibility before issuing a refund, "
    "and give the customer a clear, concise answer."
)

TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "get_order",
            "description": "Look up an order by order_id from Tomato orders database.",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string"}},
                "required": ["order_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "check_refund_eligibility",
            "description": "Check whether an order is eligible for a refund.",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string"}},
                "required": ["order_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "issue_refund",
            "description": "Issue a refund for an eligible order and record the reason.",
            "parameters": {
                "type": "object",
                "properties": {
                    "order_id": {"type": "string"},
                    "reason": {"type": "string"},
                },
                "required": ["order_id", "reason"],
            },
        },
    },
]


async def seed_orders() -> None:
    async with get_pg_conn() as conn:
        for order_id, name, phone, email, item, amount, status in SEED_ORDERS:
            delivered_at = datetime.now(timezone.utc) if status == "delivered" else None
            await conn.execute(
                """
                INSERT INTO orders (order_id, customer_name, customer_phone, customer_email, item_name, amount_inr, status, delivered_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                ON CONFLICT (order_id) DO NOTHING
                """,
                order_id,
                name,
                phone,
                email,
                item,
                amount,
                status,
                delivered_at,
            )


async def execute_tool(name: str, args: dict[str, Any]) -> dict[str, Any]:
    order_id = (args.get("order_id") or "").strip().upper()
    async with get_pg_conn() as conn:
        if name == "get_order":
            row = await conn.fetchrow("SELECT * FROM orders WHERE order_id = $1", order_id)
            if not row:
                return {"error": f"Order {order_id} not found"}
            return {
                "order_id": row["order_id"],
                "customer_name": row["customer_name"],
                "item_name": row["item_name"],
                "amount_inr": float(row["amount_inr"]),
                "status": row["status"],
                "refund_reason": row["refund_reason"],
            }

        if name == "check_refund_eligibility":
            row = await conn.fetchrow("SELECT status, amount_inr FROM orders WHERE order_id = $1", order_id)
            if not row:
                return {"eligible": False, "reason": "Order not found"}
            if row["status"] == "refunded":
                return {"eligible": False, "reason": "Order already refunded"}
            if row["status"] != "delivered":
                return {"eligible": False, "reason": f"Order status is '{row['status']}', not delivered"}
            return {"eligible": True, "amount_inr": float(row["amount_inr"])}

        if name == "issue_refund":
            reason = (args.get("reason") or "Customer request").strip()
            row = await conn.fetchrow(
                """
                UPDATE orders
                SET status = 'refunded', refund_reason = $2
                WHERE order_id = $1 AND status = 'delivered'
                RETURNING order_id, amount_inr, status
                """,
                order_id,
                reason,
            )
            if not row:
                return {"success": False, "error": "Order not found or not eligible for refund"}
            return {
                "success": True,
                "order_id": row["order_id"],
                "refunded_inr": float(row["amount_inr"]),
                "status": row["status"],
            }

    return {"error": f"Unknown tool: {name}"}


async def run_refund_agent(user_message: str, api_key: str, model: str = "auto", max_turns: int = 5) -> str:
    """Run a multi-turn tool-calling loop strictly through Tomato AI Gateway."""
    settings = get_settings()
    gateway_url = f"{settings.gateway_base_url.rstrip('/')}/v1/chat/completions"
    headers = {"Authorization": f"Bearer {api_key}"}

    # The system prompt comes from the registry (promote a version, no redeploy);
    # the built-in one is used only when the team has no "refund-agent" prompt.
    prompt: dict[str, Any] | None = {"name": "refund-agent"}
    messages: list[dict[str, Any]] = [{"role": "user", "content": user_message}]

    async with httpx.AsyncClient(timeout=45.0) as client:
        for _ in range(max_turns):
            body = {"model": model, "messages": messages, "tools": TOOLS, "temperature": 0.0}
            if prompt:
                body["prompt"] = prompt
            resp = await client.post(gateway_url, headers=headers, json=body)
            if prompt and resp.status_code == 400 and "invalid_prompt" in resp.text:
                prompt = None
                messages.insert(0, {"role": "system", "content": SYSTEM_PROMPT})
                body.pop("prompt")
                resp = await client.post(gateway_url, headers=headers, json=body)
            if resp.status_code >= 400:
                print(f"[refund_agent] Gateway error HTTP {resp.status_code}: {resp.text}")
                resp.raise_for_status()
            data = resp.json()
            choice_msg = (data.get("choices") or [{}])[0].get("message") or {}
            tool_calls = choice_msg.get("tool_calls") or []

            if not tool_calls:
                return choice_msg.get("content") or "Done."

            messages.append(
                {
                    "role": "assistant",
                    "content": choice_msg.get("content"),
                    "tool_calls": tool_calls,
                }
            )

            for tc in tool_calls:
                fn = tc.get("function") or {}
                fn_name = fn.get("name", "")
                raw_args = fn.get("arguments") or "{}"
                args = json.loads(raw_args) if isinstance(raw_args, str) else raw_args
                result = await execute_tool(fn_name, args)
                messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": tc.get("id", fn_name),
                        "name": fn_name,
                        "content": json.dumps(result),
                    }
                )

    return "Reached maximum tool-calling turns without final response."


async def main() -> None:
    api_key = os.getenv("AGENT_GATEWAY_API_KEY", "")
    query = os.getenv(
        "AGENT_QUERY",
        "Hi, I want a refund for order ORD-101 because the earbuds stopped working. My phone is +91 9876543210.",
    )
    if not api_key:
        print("[refund_agent] Set AGENT_GATEWAY_API_KEY before running.")
        return

    await init_pg_pool()
    try:
        await seed_orders()
        answer = await run_refund_agent(query, api_key)
        print(f"\n[Agent Reply]\n{answer}")
    finally:
        await close_pg_pool()


if __name__ == "__main__":
    asyncio.run(main())

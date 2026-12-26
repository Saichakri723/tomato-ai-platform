"""MCP server for the Tomato AI Platform.

Exposes read-only tools so MCP-compatible clients can query platform health,
team spend, budgets, and shadow model comparisons without touching the DB directly.
"""

import json
import httpx
from mcp.server.fastmcp import FastMCP

from shared_code.config import get_settings

mcp = FastMCP("tomato-ai-platform")


@mcp.tool()
async def top_spending_team(hours: int = 24) -> str:
    """Return the team that spent the most INR over the last N hours."""
    base = get_settings().control_plane_base_url.rstrip("/")
    async with httpx.AsyncClient(timeout=15.0, headers={"Authorization": f"Bearer {get_settings().admin_api_key}"}) as client:
        resp = await client.get(f"{base}/api/analytics/spend-by-team", params={"hours": hours})
        resp.raise_for_status()
        teams = resp.json()
    if not teams:
        return json.dumps({"message": "No spend data available."})
    top = teams[0]
    return json.dumps({"window_hours": hours, "top_team": top}, indent=2)


@mcp.tool()
async def team_budget_status(team_id: str) -> str:
    """Return budget, spent INR, remaining INR, and token usage for a given team ID."""
    base = get_settings().control_plane_base_url.rstrip("/")
    async with httpx.AsyncClient(timeout=15.0, headers={"Authorization": f"Bearer {get_settings().admin_api_key}"}) as client:
        resp = await client.get(f"{base}/api/budgets/{team_id}")
        resp.raise_for_status()
        return json.dumps(resp.json(), indent=2)


@mcp.tool()
async def platform_summary(hours: int = 24) -> str:
    """Return p50/p95 latency, error rate, cache hit rate, fallback rate, and total spend."""
    base = get_settings().control_plane_base_url.rstrip("/")
    async with httpx.AsyncClient(timeout=15.0, headers={"Authorization": f"Bearer {get_settings().admin_api_key}"}) as client:
        resp = await client.get(f"{base}/api/analytics/summary", params={"hours": hours})
        resp.raise_for_status()
        return json.dumps(resp.json(), indent=2)


@mcp.tool()
async def provider_health() -> str:
    """Return live circuit-breaker state for all upstream LLM providers."""
    base = get_settings().gateway_base_url.rstrip("/")
    async with httpx.AsyncClient(timeout=10.0) as client:
        resp = await client.get(f"{base}/v1/health/breakers")
        resp.raise_for_status()
        return json.dumps(resp.json(), indent=2)


@mcp.tool()
async def shadow_comparison_report(hours: int = 24) -> str:
    """Compare shadow candidate models against primary traffic."""
    base = get_settings().control_plane_base_url.rstrip("/")
    async with httpx.AsyncClient(timeout=15.0, headers={"Authorization": f"Bearer {get_settings().admin_api_key}"}) as client:
        resp = await client.get(f"{base}/api/analytics/shadow-report", params={"hours": hours})
        resp.raise_for_status()
        return json.dumps(resp.json(), indent=2)


if __name__ == "__main__":
    mcp.run()

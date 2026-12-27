"""MCP server for the Tomato AI Platform.

Exposes read-only tools so MCP-compatible clients can query platform health,
team spend, budgets, and shadow model comparisons without touching the DB directly.
"""

import json
import os

import httpx
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

from shared_code.config import get_settings

# Hosted by the control plane at /mcp (behind its admin key), or run over stdio.
# Host checking is off because the admin key already guards every request.
mcp = FastMCP(
    "tomato-ai-platform",
    stateless_http=True,
    json_response=True,
    transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
)


def _control_plane() -> str:
    # Inside the control plane's own container, Railway picks the port.
    if "CONTROL_PLANE_BASE_URL" not in os.environ and "PORT" in os.environ:
        return f"http://127.0.0.1:{os.environ['PORT']}"
    return get_settings().control_plane_base_url.rstrip("/")


@mcp.tool()
async def top_spending_team(hours: int = 24) -> str:
    """Return the team that spent the most INR over the last N hours."""
    base = _control_plane()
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
    base = _control_plane()
    async with httpx.AsyncClient(timeout=15.0, headers={"Authorization": f"Bearer {get_settings().admin_api_key}"}) as client:
        resp = await client.get(f"{base}/api/budgets/{team_id}")
        resp.raise_for_status()
        return json.dumps(resp.json(), indent=2)


@mcp.tool()
async def platform_summary(hours: int = 24) -> str:
    """Return p50/p95 latency, error rate, cache hit rate, fallback rate, and total spend."""
    base = _control_plane()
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
    base = _control_plane()
    async with httpx.AsyncClient(timeout=15.0, headers={"Authorization": f"Bearer {get_settings().admin_api_key}"}) as client:
        resp = await client.get(f"{base}/api/analytics/shadow-report", params={"hours": hours})
        resp.raise_for_status()
        return json.dumps(resp.json(), indent=2)


if __name__ == "__main__":
    mcp.run()

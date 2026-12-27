"""Observability & analytics API (p50, p95, error rate, spend by team, cache hit rate)."""

from typing import Optional
from uuid import UUID

from fastapi import APIRouter

from shared_code.db_connection import get_pg_conn

router = APIRouter(prefix="/api/analytics", tags=["analytics"])


@router.get("/summary")
async def get_summary(hours: int = 24, team_id: Optional[UUID] = None):
    """Aggregate gateway metrics over the last N hours."""
    async with get_pg_conn() as conn:
        if team_id:
            row = await conn.fetchrow(
                """
                SELECT
                    COUNT(*) AS total_requests,
                    COALESCE(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY latency_ms), 0) AS p50_latency_ms,
                    COALESCE(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latency_ms), 0) AS p95_latency_ms,
                    COALESCE(SUM(CASE WHEN status_code >= 400 THEN 1 ELSE 0 END)::float / NULLIF(COUNT(*), 0), 0) AS error_rate,
                    COALESCE(SUM(CASE WHEN cache_hit THEN 1 ELSE 0 END)::float / NULLIF(COUNT(*), 0), 0) AS cache_hit_rate,
                    COALESCE(SUM(CASE WHEN fallback_used THEN 1 ELSE 0 END)::float / NULLIF(COUNT(*), 0), 0) AS fallback_rate,
                    COALESCE(SUM(cost_inr), 0) AS total_spend_inr,
                    COALESCE(SUM(total_tokens), 0) AS total_tokens,
                    COALESCE(SUM(pii_redacted_count), 0) AS pii_redactions
                FROM traces
                WHERE created_at >= NOW() - ($1 || ' hours')::interval
                  AND routing_policy IS DISTINCT FROM 'shadow'
                  AND team_id = $2
                """,
                str(hours),
                team_id,
            )
        else:
            row = await conn.fetchrow(
                """
                SELECT
                    COUNT(*) AS total_requests,
                    COALESCE(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY latency_ms), 0) AS p50_latency_ms,
                    COALESCE(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latency_ms), 0) AS p95_latency_ms,
                    COALESCE(SUM(CASE WHEN status_code >= 400 THEN 1 ELSE 0 END)::float / NULLIF(COUNT(*), 0), 0) AS error_rate,
                    COALESCE(SUM(CASE WHEN cache_hit THEN 1 ELSE 0 END)::float / NULLIF(COUNT(*), 0), 0) AS cache_hit_rate,
                    COALESCE(SUM(CASE WHEN fallback_used THEN 1 ELSE 0 END)::float / NULLIF(COUNT(*), 0), 0) AS fallback_rate,
                    COALESCE(SUM(cost_inr), 0) AS total_spend_inr,
                    COALESCE(SUM(total_tokens), 0) AS total_tokens,
                    COALESCE(SUM(pii_redacted_count), 0) AS pii_redactions
                FROM traces
                WHERE created_at >= NOW() - ($1 || ' hours')::interval
                  AND routing_policy IS DISTINCT FROM 'shadow'
                """,
                str(hours),
            )

    return {
        "window_hours": hours,
        "total_requests": int(row["total_requests"]),
        "p50_latency_ms": round(float(row["p50_latency_ms"]), 2),
        "p95_latency_ms": round(float(row["p95_latency_ms"]), 2),
        "error_rate": round(float(row["error_rate"]), 4),
        "cache_hit_rate": round(float(row["cache_hit_rate"]), 4),
        "fallback_rate": round(float(row["fallback_rate"]), 4),
        "total_spend_inr": round(float(row["total_spend_inr"]), 4),
        "total_tokens": int(row["total_tokens"]),
        "pii_redactions": int(row["pii_redactions"]),
    }


@router.get("/spend-by-team")
async def get_spend_by_team(hours: int = 24):
    """Spend, request count, and error rate broken down by team."""
    async with get_pg_conn() as conn:
        rows = await conn.fetch(
            """
            SELECT
                t.id AS team_id,
                t.name AS team_name,
                t.budget_inr,
                t.spent_inr,
                COUNT(tr.id) AS requests,
                COALESCE(SUM(tr.cost_inr), 0) AS window_spend_inr,
                COALESCE(SUM(tr.total_tokens), 0) AS window_tokens,
                COALESCE(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY tr.latency_ms), 0) AS p95_latency_ms
            FROM teams t
            LEFT JOIN traces tr
              ON tr.team_id = t.id
             AND tr.created_at >= NOW() - ($1 || ' hours')::interval
             AND tr.routing_policy IS DISTINCT FROM 'shadow'
            GROUP BY t.id, t.name, t.budget_inr, t.spent_inr
            ORDER BY window_spend_inr DESC, t.spent_inr DESC
            """,
            str(hours),
        )
    return [
        {
            "team_id": str(r["team_id"]),
            "team_name": r["team_name"],
            "budget_inr": float(r["budget_inr"]),
            "spent_inr": float(r["spent_inr"]),
            "requests": int(r["requests"]),
            "window_spend_inr": round(float(r["window_spend_inr"]), 4),
            "window_tokens": int(r["window_tokens"]),
            "p95_latency_ms": round(float(r["p95_latency_ms"]), 2),
        }
        for r in rows
    ]


@router.get("/traces")
async def list_recent_traces(limit: int = 50, team_id: Optional[UUID] = None):
    """Return the most recent request traces (never containing raw PII)."""
    limit = max(1, min(limit, 500))
    async with get_pg_conn() as conn:
        if team_id:
            rows = await conn.fetch(
                "SELECT * FROM traces WHERE team_id = $1 ORDER BY created_at DESC LIMIT $2",
                team_id,
                limit,
            )
        else:
            rows = await conn.fetch(
                "SELECT * FROM traces ORDER BY created_at DESC LIMIT $1",
                limit,
            )
    return [
        {
            "id": str(r["id"]),
            "request_id": r["request_id"],
            "team_id": str(r["team_id"]) if r["team_id"] else None,
            "requested_model": r["requested_model"],
            "routed_model": r["routed_model"],
            "provider": r["provider"],
            "routing_policy": r["routing_policy"],
            "prompt_tokens": r["prompt_tokens"],
            "completion_tokens": r["completion_tokens"],
            "total_tokens": r["total_tokens"],
            "cost_inr": float(r["cost_inr"]),
            "latency_ms": r["latency_ms"],
            "ttft_ms": r["ttft_ms"],
            "cache_hit": r["cache_hit"],
            "fallback_used": r["fallback_used"],
            "fallback_from": r["fallback_from"],
            "pii_redacted_count": r["pii_redacted_count"],
            "schema_repaired": r["schema_repaired"],
            "status_code": r["status_code"],
            "error_type": r["error_type"],
            "redacted_prompt_preview": r["redacted_prompt_preview"],
            "created_at": r["created_at"].isoformat(),
        }
        for r in rows
    ]


@router.get("/shadow-report")
async def get_shadow_report(hours: int = 24):
    """Compare shadow traffic candidate models vs primary traffic."""
    async with get_pg_conn() as conn:
        rows = await conn.fetch(
            """
            SELECT
                CASE WHEN routing_policy = 'shadow' THEN 'shadow' ELSE 'primary' END AS lane,
                routed_model,
                provider,
                COUNT(*) AS requests,
                ROUND(AVG(latency_ms)::numeric, 2) AS avg_latency_ms,
                COALESCE(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latency_ms), 0) AS p95_latency_ms,
                COALESCE(AVG(cost_inr), 0) AS avg_cost_inr
            FROM traces
            WHERE created_at >= NOW() - ($1 || ' hours')::interval
              AND routed_model IS NOT NULL
            GROUP BY lane, routed_model, provider
            ORDER BY lane, requests DESC
            """,
            str(hours),
        )
    return [
        {
            "lane": r["lane"],
            "model": r["routed_model"],
            "provider": r["provider"],
            "requests": int(r["requests"]),
            "avg_latency_ms": float(r["avg_latency_ms"]),
            "p95_latency_ms": round(float(r["p95_latency_ms"]), 2),
            "avg_cost_inr": round(float(r["avg_cost_inr"]), 6),
        }
        for r in rows
    ]


@router.get("/ab-report")
async def get_ab_report(hours: int = 24):
    """Live metrics per A/B variant, per team."""
    async with get_pg_conn() as conn:
        rows = await conn.fetch(
            """
            SELECT t.name AS team_name, tr.ab_variant,
                   COUNT(*) AS requests,
                   AVG((tr.status_code >= 400)::int) AS error_rate,
                   COALESCE(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY tr.latency_ms), 0) AS p95_latency_ms,
                   AVG(tr.cost_inr) AS avg_cost_inr
            FROM traces tr JOIN teams t ON t.id = tr.team_id
            WHERE tr.ab_variant IS NOT NULL AND tr.created_at >= NOW() - ($1 || ' hours')::interval
            GROUP BY t.name, tr.ab_variant
            ORDER BY t.name, tr.ab_variant
            """,
            str(hours),
        )
    return [
        {
            "team_name": r["team_name"],
            "variant": r["ab_variant"],
            "requests": int(r["requests"]),
            "error_rate": round(float(r["error_rate"]), 4),
            "p95_latency_ms": round(float(r["p95_latency_ms"]), 2),
            "avg_cost_inr": round(float(r["avg_cost_inr"]), 6),
        }
        for r in rows
    ]

"""Routing policy, blocked topics, shadow model, and A/B config endpoints."""

import json
from typing import Any, Literal, Optional
from uuid import UUID

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from shared_code.db_connection import get_pg_conn, invalidate_team_auth_cache

router = APIRouter(prefix="/api/policies", tags=["policies"])

RoutingPolicy = Literal["cheapest", "fastest", "best_quality"]


class PolicyUpdate(BaseModel):
    default_policy: Optional[RoutingPolicy] = None
    blocked_topics: Optional[list[str]] = None
    shadow_model: Optional[str] = None
    ab_config: Optional[dict[str, Any]] = None


@router.get("/{team_id}")
async def get_policy(team_id: UUID):
    async with get_pg_conn() as conn:
        row = await conn.fetchrow(
            "SELECT id, name, default_policy, blocked_topics, shadow_model, ab_config FROM teams WHERE id = $1",
            team_id,
        )
    if row is None:
        raise HTTPException(status_code=404, detail="Team not found")
    topics = json.loads(row["blocked_topics"]) if isinstance(row["blocked_topics"], str) else row["blocked_topics"]
    ab = json.loads(row["ab_config"]) if isinstance(row["ab_config"], str) else row["ab_config"]
    return {
        "team_id": str(row["id"]),
        "team_name": row["name"],
        "default_policy": row["default_policy"],
        "blocked_topics": topics or [],
        "shadow_model": row["shadow_model"],
        "ab_config": ab,
    }


@router.put("/{team_id}")
async def update_policy(team_id: UUID, payload: PolicyUpdate):
    updates = payload.model_dump(exclude_unset=True)
    if not updates:
        raise HTTPException(status_code=400, detail="No policy fields provided")

    sets = []
    vals = []
    idx = 1
    for field, val in updates.items():
        if field in ("blocked_topics", "ab_config"):
            sets.append(f"{field} = ${idx}::jsonb")
            vals.append(json.dumps(val))
        else:
            sets.append(f"{field} = ${idx}")
            vals.append(val)
        idx += 1
    sets.append("updated_at = NOW()")
    vals.append(team_id)

    async with get_pg_conn() as conn:
        row = await conn.fetchrow(
            f"UPDATE teams SET {', '.join(sets)} WHERE id = ${idx} RETURNING id, default_policy, blocked_topics, shadow_model, ab_config",
            *vals,
        )
        if row is None:
            raise HTTPException(status_code=404, detail="Team not found")
        await invalidate_team_auth_cache(conn, team_id)

    return {"status": "updated", "team_id": str(row["id"]), "default_policy": row["default_policy"]}

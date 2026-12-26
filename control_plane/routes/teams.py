"""CRUD endpoints for Tomato product teams (budgets, policies, blocked topics)."""

import json
from datetime import datetime
from decimal import Decimal
from typing import Literal, Optional
from uuid import UUID

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from shared_code.db_connection import get_pg_conn, invalidate_team_auth_cache

router = APIRouter(prefix="/api/teams", tags=["teams"])

RoutingPolicy = Literal["cheapest", "fastest", "best_quality"]


class TeamCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=120)
    budget_inr: float = Field(default=1000.0, ge=0)
    token_budget: Optional[int] = Field(default=None, ge=0)
    default_policy: RoutingPolicy = "cheapest"
    blocked_topics: list[str] = Field(default_factory=list)


class TeamUpdate(BaseModel):
    name: Optional[str] = Field(default=None, min_length=1, max_length=120)
    budget_inr: Optional[float] = Field(default=None, ge=0)
    token_budget: Optional[int] = Field(default=None, ge=0)
    default_policy: Optional[RoutingPolicy] = None
    blocked_topics: Optional[list[str]] = None
    is_active: Optional[bool] = None


class TeamResponse(BaseModel):
    id: UUID
    name: str
    budget_inr: Decimal
    spent_inr: Decimal
    token_budget: Optional[int]
    tokens_used: int
    default_policy: str
    blocked_topics: list[str]
    is_eval: bool
    is_active: bool
    created_at: datetime
    updated_at: datetime


def _row_to_team(row) -> TeamResponse:
    topics = row["blocked_topics"]
    if isinstance(topics, str):
        topics = json.loads(topics)
    return TeamResponse(
        id=row["id"],
        name=row["name"],
        budget_inr=row["budget_inr"],
        spent_inr=row["spent_inr"],
        token_budget=row["token_budget"],
        tokens_used=row["tokens_used"],
        default_policy=row["default_policy"],
        blocked_topics=topics or [],
        is_eval=row["is_eval"],
        is_active=row["is_active"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


@router.post("", response_model=TeamResponse, status_code=201)
async def create_team(payload: TeamCreate):
    async with get_pg_conn() as conn:
        row = await conn.fetchrow(
            """
            INSERT INTO teams (name, budget_inr, token_budget, default_policy, blocked_topics)
            VALUES ($1, $2, $3, $4, $5::jsonb)
            RETURNING *
            """,
            payload.name,
            payload.budget_inr,
            payload.token_budget,
            payload.default_policy,
            json.dumps(payload.blocked_topics),
        )
    return _row_to_team(row)


@router.get("", response_model=list[TeamResponse])
async def list_teams():
    async with get_pg_conn() as conn:
        rows = await conn.fetch("SELECT * FROM teams ORDER BY created_at DESC")
    return [_row_to_team(r) for r in rows]


@router.get("/{team_id}", response_model=TeamResponse)
async def get_team(team_id: UUID):
    async with get_pg_conn() as conn:
        row = await conn.fetchrow("SELECT * FROM teams WHERE id = $1", team_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Team not found")
    return _row_to_team(row)


@router.patch("/{team_id}", response_model=TeamResponse)
async def update_team(team_id: UUID, payload: TeamUpdate):
    updates = payload.model_dump(exclude_unset=True)
    if not updates:
        raise HTTPException(status_code=400, detail="No fields provided to update")

    set_clauses = []
    values = []
    idx = 1
    for field, value in updates.items():
        if field == "blocked_topics":
            set_clauses.append(f"{field} = ${idx}::jsonb")
            values.append(json.dumps(value))
        else:
            set_clauses.append(f"{field} = ${idx}")
            values.append(value)
        idx += 1

    set_clauses.append("updated_at = NOW()")
    values.append(team_id)

    query = f"""
        UPDATE teams
        SET {', '.join(set_clauses)}
        WHERE id = ${idx}
        RETURNING *
    """

    async with get_pg_conn() as conn:
        row = await conn.fetchrow(query, *values)
        if row is None:
            raise HTTPException(status_code=404, detail="Team not found")
        # Drop cached auth contexts for this team's keys so policy/budget updates apply immediately.
        await invalidate_team_auth_cache(conn, team_id)

    return _row_to_team(row)

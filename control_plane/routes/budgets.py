"""Budget inspection and update endpoints for teams."""

from typing import Optional
from uuid import UUID

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from shared_code.db_connection import get_pg_conn, invalidate_team_auth_cache

router = APIRouter(prefix="/api/budgets", tags=["budgets"])


class BudgetUpdate(BaseModel):
    budget_inr: float = Field(..., ge=0)
    token_budget: Optional[int] = Field(default=None, ge=0)


@router.get("/{team_id}")
async def get_budget(team_id: UUID):
    async with get_pg_conn() as conn:
        row = await conn.fetchrow(
            "SELECT id, name, budget_inr, spent_inr, token_budget, tokens_used FROM teams WHERE id = $1",
            team_id,
        )
    if row is None:
        raise HTTPException(status_code=404, detail="Team not found")
    budget = float(row["budget_inr"])
    spent = float(row["spent_inr"])
    return {
        "team_id": str(row["id"]),
        "team_name": row["name"],
        "budget_inr": budget,
        "spent_inr": spent,
        "remaining_inr": max(0.0, round(budget - spent, 4)),
        "token_budget": row["token_budget"],
        "tokens_used": int(row["tokens_used"]),
    }


@router.put("/{team_id}")
async def update_budget(team_id: UUID, payload: BudgetUpdate):
    async with get_pg_conn() as conn:
        row = await conn.fetchrow(
            """
            UPDATE teams
            SET budget_inr = $1, token_budget = $2, updated_at = NOW()
            WHERE id = $3
            RETURNING id, name, budget_inr, spent_inr, token_budget, tokens_used
            """,
            payload.budget_inr,
            payload.token_budget,
            team_id,
        )
        if row is None:
            raise HTTPException(status_code=404, detail="Team not found")
        await invalidate_team_auth_cache(conn, team_id)

    return {
        "team_id": str(row["id"]),
        "budget_inr": float(row["budget_inr"]),
        "spent_inr": float(row["spent_inr"]),
        "token_budget": row["token_budget"],
        "tokens_used": int(row["tokens_used"]),
    }

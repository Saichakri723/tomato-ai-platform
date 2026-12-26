"""Eval convenience endpoints enabled when `EVAL_HOOKS_ENABLED=true`.

Allows automated test suites to provision an isolated team + API key in one call
and query which upstream providers are configured.
"""

import json
import secrets
from typing import Optional

from fastapi import APIRouter, Body, Depends, HTTPException
from pydantic import BaseModel, Field

from control_plane.routes.api_keys import generate_api_key
from shared_code.config import get_settings
from shared_code.db_connection import get_pg_conn


def require_eval_hooks_enabled() -> None:
    if not get_settings().eval_hooks_enabled:
        raise HTTPException(status_code=403, detail="Eval hooks disabled")


router = APIRouter(
    prefix="/api/eval",
    tags=["eval_hooks"],
    dependencies=[Depends(require_eval_hooks_enabled)],
)


class EvalTeamRequest(BaseModel):
    rpm: int = Field(default=60, ge=1)
    budget_inr: float = Field(default=100.0, ge=0)
    blocked_topics: list[str] = Field(default_factory=list)


class EvalTeamResponse(BaseModel):
    api_key: str


class EvalProvidersResponse(BaseModel):
    providers: list[str]


@router.post("/team", response_model=EvalTeamResponse)
async def create_eval_team(
    payload: Optional[EvalTeamRequest] = Body(default=None),
):
    """Create a disposable eval team and return a single API key for it."""
    req = payload or EvalTeamRequest()
    raw_key, key_hash, key_prefix = generate_api_key()
    team_name = f"eval-team-{secrets.token_hex(4)}"

    async with get_pg_conn() as conn:
        async with conn.transaction():
            team_id = await conn.fetchval(
                """
                INSERT INTO teams (name, budget_inr, blocked_topics, is_eval)
                VALUES ($1, $2, $3::jsonb, TRUE)
                RETURNING id
                """,
                team_name,
                req.budget_inr,
                json.dumps(req.blocked_topics),
            )

            await conn.execute(
                """
                INSERT INTO api_keys (team_id, name, key_hash, key_prefix, rpm_limit)
                VALUES ($1, $2, $3, $4, $5)
                """,
                team_id,
                "eval-default-key",
                key_hash,
                key_prefix,
                req.rpm,
            )

    return EvalTeamResponse(api_key=raw_key)


@router.get("/providers", response_model=EvalProvidersResponse)
async def get_eval_providers():
    return EvalProvidersResponse(providers=["gemini", "groq"])


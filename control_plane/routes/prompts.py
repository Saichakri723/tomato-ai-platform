"""Versioned prompt registry with zero-deploy promotion.

Teams store prompt templates with `{{variables}}`, publish sequential versions,
and promote an active version by updating `prompts.active_version_id` in Postgres
and clearing the matching Redis cache keys.
"""

import json
from datetime import datetime
from typing import Optional
from uuid import UUID

import asyncpg
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from shared_code.db_connection import get_pg_conn, get_redis

router = APIRouter(prefix="/api/prompts", tags=["prompts"])


class PromptCreate(BaseModel):
    team_id: UUID
    name: str = Field(..., min_length=1, max_length=120)
    description: Optional[str] = ""


class PromptVersionCreate(BaseModel):
    template: str = Field(..., min_length=1)
    required_variables: list[str] = Field(default_factory=list)
    notes: Optional[str] = ""


class PromptVersionResponse(BaseModel):
    id: UUID
    prompt_id: UUID
    version: int
    template: str
    required_variables: list[str]
    notes: Optional[str]
    created_at: datetime


class PromptResponse(BaseModel):
    id: UUID
    team_id: UUID
    name: str
    description: Optional[str]
    active_version_id: Optional[UUID]
    created_at: datetime
    updated_at: datetime
    versions: list[PromptVersionResponse] = Field(default_factory=list)


def _row_to_version(row) -> PromptVersionResponse:
    req_vars = row["required_variables"]
    if isinstance(req_vars, str):
        req_vars = json.loads(req_vars)
    return PromptVersionResponse(
        id=row["id"],
        prompt_id=row["prompt_id"],
        version=row["version"],
        template=row["template"],
        required_variables=req_vars or [],
        notes=row["notes"],
        created_at=row["created_at"],
    )


def _row_to_prompt(row, versions: list[PromptVersionResponse] | None = None) -> PromptResponse:
    return PromptResponse(
        id=row["id"],
        team_id=row["team_id"],
        name=row["name"],
        description=row["description"],
        active_version_id=row["active_version_id"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        versions=versions or [],
    )


@router.post("", response_model=PromptResponse, status_code=201)
async def create_prompt(payload: PromptCreate):
    try:
        async with get_pg_conn() as conn:
            row = await conn.fetchrow(
                """
                INSERT INTO prompts (team_id, name, description)
                VALUES ($1, $2, $3)
                RETURNING *
                """,
                payload.team_id,
                payload.name,
                payload.description,
            )
    except asyncpg.ForeignKeyViolationError:
        raise HTTPException(status_code=404, detail="Team not found")
    except asyncpg.UniqueViolationError:
        raise HTTPException(status_code=409, detail="Prompt with this name already exists for this team")

    return _row_to_prompt(row)


@router.post("/{prompt_id}/versions", response_model=PromptVersionResponse, status_code=201)
async def create_prompt_version(prompt_id: UUID, payload: PromptVersionCreate):
    async with get_pg_conn() as conn:
        async with conn.transaction():
            # Lock the parent prompt row to prevent race conditions on MAX(version) + 1
            prompt_row = await conn.fetchrow(
                "SELECT id, active_version_id FROM prompts WHERE id = $1 FOR UPDATE",
                prompt_id,
            )
            if prompt_row is None:
                raise HTTPException(status_code=404, detail="Prompt not found")

            next_version = await conn.fetchval(
                "SELECT COALESCE(MAX(version), 0) + 1 FROM prompt_versions WHERE prompt_id = $1",
                prompt_id,
            )

            version_row = await conn.fetchrow(
                """
                INSERT INTO prompt_versions (prompt_id, version, template, required_variables, notes)
                VALUES ($1, $2, $3, $4::jsonb, $5)
                RETURNING *
                """,
                prompt_id,
                next_version,
                payload.template,
                json.dumps(payload.required_variables),
                payload.notes,
            )

            # Auto-promote version 1 if no active version is set yet
            if next_version == 1 and prompt_row["active_version_id"] is None:
                await conn.execute(
                    """
                    UPDATE prompts
                    SET active_version_id = $1, updated_at = NOW()
                    WHERE id = $2
                    """,
                    version_row["id"],
                    prompt_id,
                )

    return _row_to_version(version_row)


@router.get("", response_model=list[PromptResponse])
async def list_prompts(team_id: Optional[UUID] = None):
    async with get_pg_conn() as conn:
        if team_id is not None:
            prompt_rows = await conn.fetch(
                "SELECT * FROM prompts WHERE team_id = $1 ORDER BY created_at DESC",
                team_id,
            )
        else:
            prompt_rows = await conn.fetch(
                "SELECT * FROM prompts ORDER BY created_at DESC"
            )

        if not prompt_rows:
            return []

        prompt_ids = [r["id"] for r in prompt_rows]
        version_rows = await conn.fetch(
            """
            SELECT * FROM prompt_versions
            WHERE prompt_id = ANY($1::uuid[])
            ORDER BY version ASC
            """,
            prompt_ids,
        )

    versions_by_prompt: dict[UUID, list[PromptVersionResponse]] = {}
    for v in version_rows:
        versions_by_prompt.setdefault(v["prompt_id"], []).append(_row_to_version(v))

    return [
        _row_to_prompt(p, versions=versions_by_prompt.get(p["id"], []))
        for p in prompt_rows
    ]


@router.get("/{prompt_id}", response_model=PromptResponse)
async def get_prompt(prompt_id: UUID):
    async with get_pg_conn() as conn:
        prompt_row = await conn.fetchrow(
            "SELECT * FROM prompts WHERE id = $1",
            prompt_id,
        )
        if prompt_row is None:
            raise HTTPException(status_code=404, detail="Prompt not found")

        version_rows = await conn.fetch(
            """
            SELECT * FROM prompt_versions
            WHERE prompt_id = $1
            ORDER BY version ASC
            """,
            prompt_id,
        )

    versions = [_row_to_version(v) for v in version_rows]
    return _row_to_prompt(prompt_row, versions=versions)


@router.post("/{prompt_id}/promote/{version_id}", response_model=PromptResponse)
async def promote_prompt_version(prompt_id: UUID, version_id: UUID):
    async with get_pg_conn() as conn:
        # Verify version_id belongs to prompt_id
        version_row = await conn.fetchrow(
            "SELECT id FROM prompt_versions WHERE id = $1 AND prompt_id = $2",
            version_id,
            prompt_id,
        )
        if version_row is None:
            raise HTTPException(
                status_code=404,
                detail="Prompt version not found for this prompt",
            )

        prompt_row = await conn.fetchrow(
            """
            UPDATE prompts
            SET active_version_id = $1, updated_at = NOW()
            WHERE id = $2
            RETURNING *
            """,
            version_id,
            prompt_id,
        )

        version_rows = await conn.fetch(
            "SELECT * FROM prompt_versions WHERE prompt_id = $1 ORDER BY version ASC",
            prompt_id,
        )

    # Clear cached active prompt in Redis (both by prompt_id and team_id:name)
    redis = get_redis()
    await redis.delete(
        f"prompt:active:{prompt_id}",
        f"prompt:active:{prompt_row['team_id']}:{prompt_row['name']}",
    )

    versions = [_row_to_version(v) for v in version_rows]
    return _row_to_prompt(prompt_row, versions=versions)

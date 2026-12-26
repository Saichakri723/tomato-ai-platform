"""API key generation, listing, and revocation for product teams.

Raw keys are returned once at creation time; Postgres only stores the SHA-256 hash
plus a short prefix for display in admin listings.
"""

import hashlib
import secrets
from datetime import datetime
from typing import Optional
from uuid import UUID

import asyncpg
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from shared_code.db_connection import get_pg_conn, get_redis

router = APIRouter(prefix="/api/keys", tags=["api_keys"])


def generate_api_key() -> tuple[str, str, str]:
    """Create a prefixed API key and return (raw_key, sha256_hash, display_prefix)."""
    raw_key = f"tm_{secrets.token_urlsafe(32)}"
    key_hash = hashlib.sha256(raw_key.encode()).hexdigest()
    key_prefix = raw_key[:10]
    return raw_key, key_hash, key_prefix


class ApiKeyCreate(BaseModel):
    team_id: UUID
    name: str = Field(..., min_length=1, max_length=120)
    rpm_limit: int = Field(default=60, ge=1)


class ApiKeyCreateResponse(BaseModel):
    id: UUID
    team_id: UUID
    name: str
    api_key: str
    key_prefix: str
    rpm_limit: int
    is_active: bool
    created_at: datetime


class ApiKeyResponse(BaseModel):
    id: UUID
    team_id: UUID
    name: str
    key_prefix: str
    rpm_limit: int
    is_active: bool
    last_used_at: Optional[datetime]
    created_at: datetime


@router.post("", response_model=ApiKeyCreateResponse, status_code=201)
async def create_api_key(payload: ApiKeyCreate):
    raw_key, key_hash, key_prefix = generate_api_key()
    try:
        async with get_pg_conn() as conn:
            row = await conn.fetchrow(
                """
                INSERT INTO api_keys (team_id, name, key_hash, key_prefix, rpm_limit)
                VALUES ($1, $2, $3, $4, $5)
                RETURNING *
                """,
                payload.team_id,
                payload.name,
                key_hash,
                key_prefix,
                payload.rpm_limit,
            )
    except asyncpg.ForeignKeyViolationError:
        raise HTTPException(status_code=404, detail="Team not found")

    return ApiKeyCreateResponse(
        id=row["id"],
        team_id=row["team_id"],
        name=row["name"],
        api_key=raw_key,
        key_prefix=row["key_prefix"],
        rpm_limit=row["rpm_limit"],
        is_active=row["is_active"],
        created_at=row["created_at"],
    )


@router.get("", response_model=list[ApiKeyResponse])
async def get_all_keys(team_id: UUID):
    async with get_pg_conn() as conn:
        rows = await conn.fetch(
            """
            SELECT id, team_id, name, key_prefix, rpm_limit, is_active, last_used_at, created_at
            FROM api_keys
            WHERE team_id = $1
            ORDER BY created_at DESC
            """,
            team_id,
        )

    return [
        ApiKeyResponse(
            id=row["id"],
            team_id=row["team_id"],
            name=row["name"],
            key_prefix=row["key_prefix"],
            rpm_limit=row["rpm_limit"],
            is_active=row["is_active"],
            last_used_at=row["last_used_at"],
            created_at=row["created_at"],
        )
        for row in rows
    ]


@router.delete("/{key_id}")
async def delete_key(key_id: UUID):
    async with get_pg_conn() as conn:
        row = await conn.fetchrow(
            """
            UPDATE api_keys
            SET is_active = FALSE
            WHERE id = $1
            RETURNING id, key_hash
            """,
            key_id,
        )

    if row is None:
        raise HTTPException(status_code=404, detail="API key not found")

    # Drop the Redis auth cache entry so revocation takes effect right away.
    await get_redis().delete(f"api_key:{row['key_hash']}")

    return {"status": "revoked", "id": str(row["id"])}


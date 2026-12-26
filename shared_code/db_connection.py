"""Shared async Postgres pool (asyncpg) and Redis client helpers."""

from contextlib import asynccontextmanager
from pathlib import Path
from typing import AsyncIterator, Optional

import asyncpg
import redis.asyncio as aioredis

from shared_code.config import get_settings

_pg_pool: Optional[asyncpg.Pool] = None
_redis_client: Optional[aioredis.Redis] = None


async def init_pg_pool(min_size: int = 2, max_size: int = 15) -> asyncpg.Pool:
    """Initialize the global asyncpg connection pool once on service startup."""
    global _pg_pool
    if _pg_pool is None:
        settings = get_settings()
        _pg_pool = await asyncpg.create_pool(
            dsn=settings.database_url,
            min_size=min_size,
            max_size=max_size,
        )
    return _pg_pool


async def close_pg_pool() -> None:
    """Close the global asyncpg connection pool cleanly on shutdown."""
    global _pg_pool
    if _pg_pool is not None:
        await _pg_pool.close()
        _pg_pool = None


def get_pg_pool() -> asyncpg.Pool:
    """Return the initialized asyncpg pool (raises if called before startup)."""
    if _pg_pool is None:
        raise RuntimeError("Postgres pool not initialized. Call init_pg_pool() first.")
    return _pg_pool


@asynccontextmanager
async def get_pg_conn() -> AsyncIterator[asyncpg.Connection]:
    """Acquire a single Postgres connection from the pool safely."""
    pool = get_pg_pool()
    async with pool.acquire() as conn:
        yield conn


async def init_redis() -> aioredis.Redis:
    """Initialize the global async Redis client once on service startup."""
    global _redis_client
    if _redis_client is None:
        settings = get_settings()
        _redis_client = aioredis.from_url(
            settings.redis_url,
            decode_responses=True,
        )
    return _redis_client


async def close_redis() -> None:
    """Close the global Redis client cleanly on shutdown."""
    global _redis_client
    if _redis_client is not None:
        await _redis_client.aclose()
        _redis_client = None


def get_redis() -> aioredis.Redis:
    """Return the initialized async Redis client (raises if called before startup)."""
    if _redis_client is None:
        raise RuntimeError("Redis client not initialized. Call init_redis() first.")
    return _redis_client


async def check_postgres_health() -> bool:
    """Return True if Postgres responds to SELECT 1."""
    try:
        async with get_pg_conn() as conn:
            val = await conn.fetchval("SELECT 1")
            return val == 1
    except Exception:
        return False


async def check_redis_health() -> bool:
    """Return True if Redis responds to PING."""
    try:
        return bool(await get_redis().ping())
    except Exception:
        return False


async def invalidate_team_auth_cache(conn: asyncpg.Connection, team_id) -> None:
    """Drop cached api_key auth entries for a team so budget/policy edits apply right away."""
    rows = await conn.fetch("SELECT key_hash FROM api_keys WHERE team_id = $1", team_id)
    redis = get_redis()
    keys_to_delete = [f"team:config:{team_id}"] + [f"api_key:{r['key_hash']}" for r in rows]
    await redis.delete(*keys_to_delete)


async def ensure_schema_initialized() -> None:
    """Apply shared_code/schema.sql idempotently so fresh Postgres instances work out of the box."""
    schema_path = Path(__file__).with_name("schema.sql")
    sql = schema_path.read_text(encoding="utf-8")
    async with get_pg_conn() as conn:
        await conn.execute(sql)

"""Bearer API key authentication dependency for the gateway.

Checks Redis first (`api_key:{key_hash}`) to avoid hitting Postgres on every request,
falling back to a join across `api_keys` and `teams` on a cache miss.
"""

import hashlib
import json
from decimal import Decimal
from typing import Optional
from uuid import UUID

from fastapi import HTTPException, Security
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, Field

from shared_code.db_connection import get_pg_conn, get_redis

AUTH_CACHE_TTL_SECONDS = 60


class AuthContext(BaseModel):
    api_key_id: UUID
    team_id: UUID
    team_name: str
    rpm_limit: int
    budget_inr: Decimal
    spent_inr: Decimal
    token_budget: Optional[int] = None
    default_policy: str
    blocked_topics: list[str] = Field(default_factory=list)
    shadow_model: Optional[str] = None
    ab_config: Optional[dict] = None
    key_hash: str


def _unauthorized(message: str) -> HTTPException:
    return HTTPException(
        status_code=401,
        detail={
            "error": {
                "message": message,
                "type": "authentication_error",
                "code": "invalid_api_key",
            }
        },
    )


# A security scheme (not a Header parameter) so /docs offers "Authorize":
# Swagger UI never sends a typed `authorization` parameter.
bearer_scheme = HTTPBearer(auto_error=False)


async def authenticate_request(
    credentials: Optional[HTTPAuthorizationCredentials] = Security(bearer_scheme),
) -> AuthContext:
    if credentials is None:
        raise _unauthorized("Missing or invalid Authorization header. Expected: Bearer <api_key>")

    raw_key = credentials.credentials.strip()
    if not raw_key:
        raise _unauthorized("API key cannot be empty.")

    key_hash = hashlib.sha256(raw_key.encode()).hexdigest()
    cache_key = f"api_key:{key_hash}"
    redis = get_redis()

    # Fast path: serve from Redis cache if present.
    cached_json = await redis.get(cache_key)
    if cached_json:
        return AuthContext.model_validate_json(cached_json)

    # Cache miss: load key and team settings from Postgres.
    async with get_pg_conn() as conn:
        row = await conn.fetchrow(
            """
            SELECT
                k.id AS api_key_id,
                k.team_id,
                k.rpm_limit,
                k.key_hash,
                t.name AS team_name,
                t.budget_inr,
                t.spent_inr,
                t.token_budget,
                t.default_policy,
                t.blocked_topics,
                t.shadow_model,
                t.ab_config
            FROM api_keys k
            JOIN teams t ON t.id = k.team_id
            WHERE k.key_hash = $1
              AND k.is_active = TRUE
              AND t.is_active = TRUE
            """,
            key_hash,
        )

    if row is None:
        raise _unauthorized("Invalid or revoked API key.")

    topics = row["blocked_topics"]
    if isinstance(topics, str):
        topics = json.loads(topics)

    ab_config = row["ab_config"]
    if isinstance(ab_config, str):
        ab_config = json.loads(ab_config)

    ctx = AuthContext(
        api_key_id=row["api_key_id"],
        team_id=row["team_id"],
        team_name=row["team_name"],
        rpm_limit=row["rpm_limit"],
        budget_inr=row["budget_inr"],
        spent_inr=row["spent_inr"],
        token_budget=row["token_budget"],
        default_policy=row["default_policy"],
        blocked_topics=topics or [],
        shadow_model=row["shadow_model"],
        ab_config=ab_config,
        key_hash=row["key_hash"],
    )

    # Cache serialized AuthContext in Redis for 60s
    await redis.set(cache_key, ctx.model_dump_json(), ex=AUTH_CACHE_TTL_SECONDS)

    return ctx

"""Resolve `{"prompt": {...}}` to the team's promoted version, without a redeploy."""

import json
from typing import Any

from shared_code.db_connection import get_pg_conn, get_redis

CACHE_TTL_SECONDS = 300  # promotion also deletes the key, so changes apply at once


class PromptError(ValueError):
    pass


def render_template(template: str, variables: dict[str, Any]) -> str:
    for key, value in variables.items():
        template = template.replace(f"{{{{{key}}}}}", str(value))
    return template


async def resolve_prompt(team_id: str, name: str, variables: dict[str, Any]) -> tuple[str, str]:
    """Return (version_id, rendered_text) for the active version of `name`."""
    redis = get_redis()
    cache_key = f"prompt:active:{team_id}:{name}"
    cached = await redis.get(cache_key)
    if cached:
        version = json.loads(cached)
    else:
        async with get_pg_conn() as conn:
            row = await conn.fetchrow(
                """
                SELECT v.id, v.template, v.required_variables
                FROM prompts p JOIN prompt_versions v ON v.id = p.active_version_id
                WHERE p.team_id = $1::uuid AND p.name = $2
                """,
                team_id,
                name,
            )
        if row is None:
            raise PromptError(f"No promoted prompt named '{name}' for this team.")
        required = row["required_variables"]
        if isinstance(required, str):
            required = json.loads(required)
        version = {"id": str(row["id"]), "template": row["template"], "required": required or []}
        await redis.set(cache_key, json.dumps(version), ex=CACHE_TTL_SECONDS)

    missing = [v for v in version["required"] if v not in variables]
    if missing:
        raise PromptError(f"Prompt '{name}' is missing variables: {', '.join(missing)}")
    return version["id"], render_template(version["template"], variables)

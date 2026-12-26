"""Pinecone-backed semantic cache with per-team namespace isolation and safety guards.

Safety guarantees (stops cache from serving wrong answers):
  1. Hard tenant isolation: Pinecone `namespace = str(team_id)` so Team A NEVER sees Team B's answers.
  2. Bypass unsafe requests: never cache tool calls or high-temperature (> 0.3) requests.
  3. Metadata guards: match `system_prompt_hash` and `entity_signature` (extracted numbers/order IDs)
     so "refund order 101" NEVER hits "refund order 102".
  4. Configurable similarity threshold & TTL, fail-open on timeout/error.
  5. Hit/miss counters stored in Redis for dashboard & observability metrics.
"""

import hashlib
import json
import re
import time
from typing import Any

import httpx

from data_plane.cache.embeddings import get_embedding
from data_plane.schemas import ChatCompletionRequest
from shared_code.config import get_settings
from shared_code.db_connection import get_redis

ENTITY_NUM_RE = re.compile(r"\b(?:ord[-_#]?\w+|\d{2,})\b", re.IGNORECASE)

_pinecone_index = None


def _get_pinecone_index():
    global _pinecone_index
    if _pinecone_index is not None:
        return _pinecone_index
    settings = get_settings()
    if not settings.pinecone_api_key:
        return None
    try:
        from pinecone import Pinecone

        pc = Pinecone(api_key=settings.pinecone_api_key)
        _pinecone_index = pc.Index(settings.pinecone_index_name)
        return _pinecone_index
    except Exception:
        return None


def is_cacheable(request: ChatCompletionRequest) -> bool:
    """Return True only when caching is safe for this request."""
    if request.stream:
        return False
    if request.tools:
        return False
    if (request.temperature or 0.0) > 0.3:
        return False
    return True


def _extract_cache_parts(request: ChatCompletionRequest) -> tuple[str, str, str]:
    """Return (user_text, system_hash, entity_signature)."""
    system_parts: list[str] = []
    user_parts: list[str] = []
    for m in request.messages:
        content = m.content if isinstance(m.content, str) else json.dumps(m.content or "")
        if m.role == "system":
            system_parts.append(content)
        elif m.role == "user":
            user_parts.append(content)

    user_text = "\n".join(user_parts).strip()
    sys_hash = hashlib.sha256("\n".join(system_parts).encode()).hexdigest()[:16]
    entities = sorted(set(x.lower() for x in ENTITY_NUM_RE.findall(user_text)))
    entity_sig = hashlib.sha256(",".join(entities).encode()).hexdigest()[:16]
    return user_text, sys_hash, entity_sig


async def _record_metric(team_id: str, hit: bool) -> None:
    try:
        redis = get_redis()
        field = "hits" if hit else "misses"
        await redis.hincrby(f"cache:stats:{team_id}", field, 1)
    except Exception:
        pass


async def lookup_cache(
    team_id: str,
    request: ChatCompletionRequest,
    http_client: httpx.AsyncClient | None = None,
) -> dict[str, Any] | None:
    """Query Pinecone inside team's isolated namespace; fail-open on any error."""
    if not is_cacheable(request):
        return None

    index = _get_pinecone_index()
    if index is None:
        return None

    settings = get_settings()
    user_text, sys_hash, entity_sig = _extract_cache_parts(request)
    if not user_text:
        return None

    try:
        vector = await get_embedding(user_text, http_client)
        result = index.query(
            namespace=str(team_id),
            vector=vector,
            top_k=1,
            include_metadata=True,
            filter={
                "system_hash": {"$eq": sys_hash},
                "entity_sig": {"$eq": entity_sig},
            },
        )
        matches = getattr(result, "matches", None) or (result.get("matches", []) if isinstance(result, dict) else [])
        if not matches:
            await _record_metric(team_id, hit=False)
            return None

        top = matches[0]
        score = float(getattr(top, "score", 0.0) if not isinstance(top, dict) else top.get("score", 0.0))
        meta = getattr(top, "metadata", {}) if not isinstance(top, dict) else top.get("metadata", {})

        if score < settings.semantic_cache_threshold:
            await _record_metric(team_id, hit=False)
            return None

        created_at = float(meta.get("created_at", 0))
        ttl = int(meta.get("ttl_seconds", settings.semantic_cache_ttl_seconds))
        if (time.time() - created_at) > ttl:
            await _record_metric(team_id, hit=False)
            return None

        cached_response = json.loads(meta["response_json"])
        await _record_metric(team_id, hit=True)
        return cached_response
    except Exception:
        # Fail-open: slow/broken cache never blocks live LLM calls
        return None


async def store_cache(
    team_id: str,
    request: ChatCompletionRequest,
    response_payload: dict[str, Any],
    http_client: httpx.AsyncClient | None = None,
) -> None:
    """Upsert a cacheable response into Pinecone under the team's namespace."""
    if not is_cacheable(request):
        return

    index = _get_pinecone_index()
    if index is None:
        return

    settings = get_settings()
    user_text, sys_hash, entity_sig = _extract_cache_parts(request)
    if not user_text:
        return

    try:
        vector = await get_embedding(user_text, http_client)
        vec_id = hashlib.sha256(
            f"{team_id}:{sys_hash}:{entity_sig}:{user_text}".encode()
        ).hexdigest()[:32]
        index.upsert(
            namespace=str(team_id),
            vectors=[
                {
                    "id": vec_id,
                    "values": vector,
                    "metadata": {
                        "team_id": str(team_id),
                        "system_hash": sys_hash,
                        "entity_sig": entity_sig,
                        "created_at": time.time(),
                        "ttl_seconds": settings.semantic_cache_ttl_seconds,
                        "response_json": json.dumps(response_payload)[:38000],
                    },
                }
            ],
        )
    except Exception:
        # Never fail a user request because cache write failed
        return

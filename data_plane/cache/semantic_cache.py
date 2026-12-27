"""Redis-backed semantic cache, isolated per team.

How a wrong answer is prevented:
  1. Tenant isolation: the team id is part of every Redis key.
  2. Tools, streaming and temperature > 0.3 are never cached.
  3. Entries only match inside one "bucket": same system prompt, earlier turns,
     requested model, output settings, and the same numbers / order IDs in the
     question, so "refund order 101" never hits "refund order 102".
  4. An identical question hits directly. A reworded one needs cosine similarity
     of real embeddings at or above SEMANTIC_CACHE_THRESHOLD.
  5. Entries expire after SEMANTIC_CACHE_TTL_SECONDS. Any cache error is a miss.
"""

import asyncio
import hashlib
import json
import logging
import re
import time
from typing import Any

import httpx

from data_plane.cache.embeddings import get_embedding
from data_plane.schemas import ChatCompletionRequest
from shared_code.config import get_settings
from shared_code.db_connection import get_redis

logger = logging.getLogger(__name__)

ENTITY_NUM_RE = re.compile(r"\b(?:ord[-_#]?\w+|\d+)\b", re.IGNORECASE)
MAX_ENTRIES_PER_BUCKET = 200


def is_cacheable(request: ChatCompletionRequest) -> bool:
    """Return True only when caching is safe for this request."""
    if request.stream or request.tools:
        return False
    return (request.temperature or 0.0) <= 0.3


def _text(content: Any) -> str:
    return content if isinstance(content, str) else json.dumps(content or "", ensure_ascii=False)


def _sha(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()[:32]


def cache_parts(team_id: str, request: ChatCompletionRequest) -> tuple[str, str]:
    """Return (bucket_key, question). Only the last message is compared by meaning."""
    *context, last = request.messages
    question = _text(last.content).strip()
    fingerprint = json.dumps(
        [
            [(m.role, _text(m.content)) for m in context],
            last.role,
            request.model,
            request.max_tokens,
            request.response_format,
            sorted(x.lower() for x in ENTITY_NUM_RE.findall(question)),
        ],
        ensure_ascii=False,
    )
    return f"cache:{team_id}:{_sha(fingerprint)}", question


def _dot(a: list[float], b: list[float]) -> float:
    return sum(x * y for x, y in zip(a, b))


async def _record_metric(team_id: str, hit: bool) -> None:
    await get_redis().hincrby(f"cache:stats:{team_id}", "hits" if hit else "misses", 1)


async def lookup_cache(
    team_id: str,
    request: ChatCompletionRequest,
    http_client: httpx.AsyncClient | None = None,
) -> dict[str, Any] | None:
    """Return a cached response for this team, or None."""
    if not is_cacheable(request):
        return None
    try:
        redis = get_redis()
        bucket, question = cache_parts(team_id, request)
        if not question:
            return None
        now = time.time()

        response = None
        exact = await redis.hget(bucket, _sha(question))
        if exact:
            entry = json.loads(exact)
            if entry["expires_at"] > now:
                response = entry["response"]

        if response is None:
            entries = [json.loads(v) for v in await redis.hvals(bucket)]
            entries = [e for e in entries if e["expires_at"] > now and e["vector"]]
            # An empty bucket can't match, so don't pay for an embedding call.
            vector = await get_embedding(question, http_client) if entries else None
            if vector:
                best = max(entries, key=lambda e: _dot(vector, e["vector"]))
                if _dot(vector, best["vector"]) >= get_settings().semantic_cache_threshold:
                    response = best["response"]

        await _record_metric(team_id, hit=response is not None)
        return response
    except Exception as exc:
        logger.warning("cache lookup failed: %s", exc)
        return None


async def store_cache(
    team_id: str,
    request: ChatCompletionRequest,
    response_payload: dict[str, Any],
    http_client: httpx.AsyncClient | None = None,
) -> None:
    """Save a cacheable response. The exact-match entry is written before embedding."""
    if not is_cacheable(request):
        return
    try:
        redis = get_redis()
        bucket, question = cache_parts(team_id, request)
        if not question or await redis.hlen(bucket) >= MAX_ENTRIES_PER_BUCKET:
            return
        ttl = get_settings().semantic_cache_ttl_seconds
        entry = {"expires_at": time.time() + ttl, "vector": None, "response": response_payload}
        await redis.hset(bucket, _sha(question), json.dumps(entry))
        await redis.expire(bucket, ttl)
        entry["vector"] = await get_embedding(question, http_client)
        if entry["vector"]:
            await redis.hset(bucket, _sha(question), json.dumps(entry))
    except Exception as exc:
        logger.warning("cache write failed: %s", exc)

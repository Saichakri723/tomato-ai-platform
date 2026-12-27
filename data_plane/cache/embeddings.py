"""Gemini embeddings for the semantic cache."""

import logging
import math

import httpx

from shared_code.config import get_settings

EMBEDDING_MODEL = "gemini-embedding-2"
EMBEDDING_DIM = 256
logger = logging.getLogger(__name__)


def _normalize(vec: list[float]) -> list[float]:
    norm = math.sqrt(sum(v * v for v in vec)) or 1.0
    return [v / norm for v in vec]


async def get_embedding(text: str, http_client: httpx.AsyncClient | None = None) -> list[float] | None:
    """Return a unit vector, or None when no real embedding is available.

    There is deliberately no local stand-in: word-overlap vectors score "is X
    allowed" and "is X not allowed" as near-identical, which serves wrong answers.
    Without an embedding the cache still matches identical prompts.
    """
    settings = get_settings()
    if not settings.gemini_api_key or http_client is None:
        return None
    try:
        resp = await http_client.post(
            f"{settings.gemini_api_base}/models/{EMBEDDING_MODEL}:embedContent",
            headers={"x-goog-api-key": settings.gemini_api_key},
            json={
                "model": f"models/{EMBEDDING_MODEL}",
                "content": {"parts": [{"text": text[:2000]}]},
                "outputDimensionality": EMBEDDING_DIM,
            },
            timeout=3.0,
        )
        if resp.status_code != 200:
            logger.warning("embedding failed: HTTP %s", resp.status_code)
            return None
        values = resp.json().get("embedding", {}).get("values")
        return _normalize(values) if values else None
    except Exception as exc:
        logger.warning("embedding failed: %s", type(exc).__name__)
        return None

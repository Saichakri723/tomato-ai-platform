"""Embedding generation for semantic caching (Gemini text-embedding-004 with safe fallback)."""

import hashlib
import math
from typing import Sequence

import httpx

from shared_code.config import get_settings

EMBEDDING_DIM = 256
GEMINI_EMBED_URL = (
    "https://generativelanguage.googleapis.com/v1beta/models/text-embedding-004:embedContent"
)


def _deterministic_local_embedding(text: str, dim: int = EMBEDDING_DIM) -> list[float]:
    """Fast, zero-network fallback embedding (hashed bag-of-words n-grams, L2-normalized).

    Keeps the semantic cache usable in offline/unit-test environments without blocking requests.
    """
    vec = [0.0] * dim
    tokens = text.lower().split()
    if not tokens:
        return vec
    for tok in tokens:
        digest = hashlib.sha256(tok.encode("utf-8")).digest()
        idx = int.from_bytes(digest[:2], "big") % dim
        sign = 1.0 if (digest[2] & 1) == 0 else -1.0
        vec[idx] += sign
    norm = math.sqrt(sum(v * v for v in vec)) or 1.0
    return [v / norm for v in vec]


def _truncate_and_normalize(vec: Sequence[float], dim: int = EMBEDDING_DIM) -> list[float]:
    sliced = list(vec[:dim])
    if len(sliced) < dim:
        sliced.extend([0.0] * (dim - len(sliced)))
    norm = math.sqrt(sum(v * v for v in sliced)) or 1.0
    return [v / norm for v in sliced]


async def get_embedding(
    text: str,
    http_client: httpx.AsyncClient | None = None,
) -> list[float]:
    """Generate an embedding vector using Gemini if configured, else local fallback."""
    settings = get_settings()
    if settings.gemini_api_key and http_client is not None:
        try:
            resp = await http_client.post(
                f"{GEMINI_EMBED_URL}?key={settings.gemini_api_key}",
                json={
                    "model": "models/text-embedding-004",
                    "content": {"parts": [{"text": text[:2000]}]},
                    "outputDimensionality": EMBEDDING_DIM,
                },
                timeout=3.0,
            )
            if resp.status_code == 200:
                values = resp.json().get("embedding", {}).get("values")
                if values:
                    return _truncate_and_normalize(values, EMBEDDING_DIM)
        except Exception:
            pass
    return _deterministic_local_embedding(text, EMBEDDING_DIM)

"""Shared base class and error type for upstream LLM provider adapters.

Keeps Gemini and Groq behind the same interface so routing, retries, and circuit
breaking don't need provider-specific branches.
"""

from abc import ABC, abstractmethod
from typing import Any, AsyncIterator

import httpx

from data_plane.schemas import ChatCompletionRequest


class ProviderError(Exception):
    """Normalized exception raised by any LLM provider adapter."""

    def __init__(
        self,
        provider: str,
        status_code: int,
        message: str,
        retryable: bool = False,
    ) -> None:
        self.provider = provider
        self.status_code = status_code
        self.message = message
        self.retryable = retryable
        super().__init__(f"[{provider}] ({status_code}) {message}")


class BaseProvider(ABC):
    """Abstract interface implemented by every LLM provider (Gemini, Groq, etc.)."""

    name: str

    @abstractmethod
    async def chat_completion(
        self,
        request: ChatCompletionRequest,
        model: str,
        http_client: httpx.AsyncClient,
    ) -> dict[str, Any]:
        """Execute a non-streaming completion and return an OpenAI-compatible dict."""
        raise NotImplementedError

    @abstractmethod
    def chat_completion_stream(
        self,
        request: ChatCompletionRequest,
        model: str,
        http_client: httpx.AsyncClient,
    ) -> AsyncIterator[str]:
        """Yield OpenAI-compatible SSE chunks (`data: {...}\\n\\n`) ending with `data: [DONE]\\n\\n`."""
        raise NotImplementedError


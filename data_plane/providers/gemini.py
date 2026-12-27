"""Google Gemini adapter using Gemini's OpenAI-compatible chat completions endpoint."""

import json
import time
import uuid
from typing import Any, AsyncIterator

import httpx

from data_plane.providers.base import BaseProvider, ProviderError
from data_plane.schemas import ChatCompletionRequest
from shared_code.config import get_settings

GEMINI_OPENAI_CHAT_URL = "https://generativelanguage.googleapis.com/v1beta/openai/chat/completions"

# Gemini 3 rejects tool-call history without its "thought signature". Calls made
# by another model (fallback mid-conversation) have none, so send Google's
# documented placeholder for that case.
def _with_thought_signatures(message: dict[str, Any]) -> dict[str, Any]:
    calls = message.get("tool_calls")
    if not calls:
        return message
    placeholder = {"google": {"thought_signature": "skip_thought_signature_validator"}}
    return {**message, "tool_calls": [{"extra_content": placeholder, **c} for c in calls]}


class GeminiProvider(BaseProvider):
    name: str = "gemini"

    def __init__(self) -> None:
        settings = get_settings()
        self.api_key: str = settings.gemini_api_key
        self.timeout: float = getattr(settings, "provider_timeout_seconds", 30.0)

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }

    def _build_payload(
        self,
        request: ChatCompletionRequest,
        model: str,
        *,
        stream: bool,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "model": model,
            "messages": [_with_thought_signatures(m.model_dump(exclude_none=True)) for m in request.messages],
            "stream": stream,
        }
        if request.temperature is not None:
            payload["temperature"] = request.temperature
        if request.max_tokens is not None:
            payload["max_tokens"] = request.max_tokens
        if request.tools is not None:
            payload["tools"] = request.tools
        if request.tool_choice is not None:
            payload["tool_choice"] = request.tool_choice
        if request.response_format is not None:
            payload["response_format"] = request.response_format
        if stream:
            payload["stream_options"] = {"include_usage": True}

        return payload

    def _raise_for_error_status(self, status_code: int, body_text: str) -> None:
        if status_code < 400:
            return
        retryable = status_code == 429 or status_code >= 500
        raise ProviderError(
            provider=self.name,
            status_code=status_code,
            message=body_text[:500] or f"HTTP {status_code}",
            retryable=retryable,
        )

    async def chat_completion(
        self,
        request: ChatCompletionRequest,
        model: str,
        http_client: httpx.AsyncClient,
    ) -> dict[str, Any]:
        payload = self._build_payload(request, model, stream=False)

        try:
            resp = await http_client.post(
                GEMINI_OPENAI_CHAT_URL,
                headers=self._headers(),
                json=payload,
                timeout=self.timeout,
            )
        except httpx.TimeoutException as exc:
            raise ProviderError(
                provider=self.name,
                status_code=504,
                message=f"Gemini request timed out: {exc}",
                retryable=True,
            ) from exc
        except httpx.RequestError as exc:
            raise ProviderError(
                provider=self.name,
                status_code=502,
                message=f"Gemini network error: {exc}",
                retryable=True,
            ) from exc

        self._raise_for_error_status(resp.status_code, resp.text)

        data = resp.json()

        # Normalize OpenAI-compatible response fields and ensure `usage` is present
        data.setdefault("id", f"chatcmpl-{uuid.uuid4().hex[:24]}")
        data.setdefault("object", "chat.completion")
        data.setdefault("created", int(time.time()))
        data.setdefault("model", model)

        usage = data.get("usage") or {}
        prompt_tokens = int(usage.get("prompt_tokens", 0))
        completion_tokens = int(usage.get("completion_tokens", 0))
        total_tokens = int(usage.get("total_tokens", prompt_tokens + completion_tokens))
        data["usage"] = {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": total_tokens,
        }

        return data

    async def chat_completion_stream(
        self,
        request: ChatCompletionRequest,
        model: str,
        http_client: httpx.AsyncClient,
    ) -> AsyncIterator[str]:
        payload = self._build_payload(request, model, stream=True)

        try:
            async with http_client.stream(
                "POST",
                GEMINI_OPENAI_CHAT_URL,
                headers=self._headers(),
                json=payload,
                timeout=self.timeout,
            ) as resp:
                # Check status BEFORE streaming chunks so 429/5xx triggers fallback
                if resp.status_code >= 400:
                    err_bytes = await resp.aread()
                    self._raise_for_error_status(
                        resp.status_code,
                        err_bytes.decode("utf-8", errors="replace"),
                    )

                saw_done = False
                async for line in resp.aiter_lines():
                    line = line.strip()
                    if not line or not line.startswith("data:"):
                        continue

                    data_part = line.removeprefix("data:").strip()
                    if data_part == "[DONE]":
                        saw_done = True
                        yield "data: [DONE]\n\n"
                        break

                    # Validate/re-serialize JSON cleanly and ensure model field is populated
                    try:
                        chunk_obj = json.loads(data_part)
                        chunk_obj.setdefault("model", model)
                        yield f"data: {json.dumps(chunk_obj)}\n\n"
                    except json.JSONDecodeError:
                        yield f"data: {data_part}\n\n"

                if not saw_done:
                    yield "data: [DONE]\n\n"

        except ProviderError:
            raise
        except httpx.TimeoutException as exc:
            raise ProviderError(
                provider=self.name,
                status_code=504,
                message=f"Gemini stream timed out: {exc}",
                retryable=True,
            ) from exc
        except httpx.RequestError as exc:
            raise ProviderError(
                provider=self.name,
                status_code=502,
                message=f"Gemini stream network error: {exc}",
                retryable=True,
            ) from exc


"""OpenAI-compatible request and response schemas for `POST /v1/chat/completions`."""

import time
import uuid
from typing import Any, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, model_validator


class ChatMessage(BaseModel):
    role: Literal["system", "user", "assistant", "tool"]
    content: Optional[str | list[Any]] = None
    name: Optional[str] = None
    tool_call_id: Optional[str] = None
    tool_calls: Optional[list[dict[str, Any]]] = None


class FunctionDefinition(BaseModel):
    name: str = Field(..., min_length=1)
    description: Optional[str] = None
    parameters: Optional[dict[str, Any]] = None


class ToolDefinition(BaseModel):
    type: Literal["function"] = "function"
    function: FunctionDefinition


class PromptRef(BaseModel):
    """Gateway extension: render the team's promoted prompt version server-side."""

    name: str = Field(..., min_length=1)
    variables: dict[str, Any] = Field(default_factory=dict)


class ChatCompletionRequest(BaseModel):
    # Ignore extra OpenAI SDK fields we don't explicitly handle so client upgrades don't 422.
    model_config = ConfigDict(extra="ignore")

    model: str = Field(default="auto", min_length=1)
    messages: list[ChatMessage] = Field(default_factory=list)
    prompt: Optional[PromptRef] = None
    stream: bool = False
    temperature: Optional[float] = Field(default=0.7, ge=0.0, le=2.0)
    max_tokens: Optional[int] = Field(default=None, ge=1)
    tools: Optional[list[dict[str, Any]]] = None
    tool_choice: Optional[str | dict[str, Any]] = None
    response_format: Optional[dict[str, Any]] = None
    stream_options: Optional[dict[str, Any]] = None

    @model_validator(mode="after")
    def _needs_input(self) -> "ChatCompletionRequest":
        if not self.messages and not self.prompt:
            raise ValueError("Provide `messages` or `prompt`.")
        return self


class UsageStats(BaseModel):
    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0


class ChatCompletionChoice(BaseModel):
    index: int = 0
    message: ChatMessage
    finish_reason: Optional[str] = "stop"


class ChatCompletionResponse(BaseModel):
    id: str = Field(default_factory=lambda: f"chatcmpl-{uuid.uuid4().hex[:24]}")
    object: Literal["chat.completion"] = "chat.completion"
    created: int = Field(default_factory=lambda: int(time.time()))
    model: str
    choices: list[ChatCompletionChoice]
    usage: UsageStats

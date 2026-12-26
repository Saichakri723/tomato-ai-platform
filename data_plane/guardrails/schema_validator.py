"""JSON-schema output validation with a single automatic repair retry."""

import json
from typing import Any

from jsonschema import ValidationError, validate

from data_plane.schemas import ChatCompletionRequest, ChatMessage


def extract_json_schema(response_format: dict[str, Any] | None) -> dict[str, Any] | None:
    """Extract JSON Schema dict from OpenAI `response_format` if present."""
    if not response_format or not isinstance(response_format, dict):
        return None
    if response_format.get("type") == "json_schema":
        js = response_format.get("json_schema")
        if isinstance(js, dict) and isinstance(js.get("schema"), dict):
            return js["schema"]
    return None


def validate_json_output(content: str, schema: dict[str, Any]) -> tuple[bool, str | None]:
    """Parse content as JSON (stripping markdown fences if any) and validate against schema."""
    text = (content or "").strip()
    if text.startswith("```"):
        lines = text.splitlines()
        if len(lines) >= 2 and lines[-1].strip().startswith("```"):
            text = "\n".join(lines[1:-1]).strip()

    try:
        parsed = json.loads(text)
    except json.JSONDecodeError as exc:
        return False, f"Output is not valid JSON: {exc}"

    try:
        validate(instance=parsed, schema=schema)
    except ValidationError as exc:
        return False, f"JSON schema validation failed at {list(exc.path)}: {exc.message}"

    return True, None


def build_repair_request(
    original_request: ChatCompletionRequest,
    bad_output: str,
    error_message: str,
    schema: dict[str, Any],
) -> ChatCompletionRequest:
    """Build a single repair-retry request instructing the model to fix its JSON output."""
    repair_messages = list(original_request.messages) + [
        ChatMessage(role="assistant", content=bad_output),
        ChatMessage(
            role="user",
            content=(
                "Your previous response did not satisfy the required JSON schema.\n"
                f"Validation error: {error_message}\n"
                f"Required JSON Schema: {json.dumps(schema)}\n"
                "Respond with ONLY valid JSON matching the schema and nothing else."
            ),
        ),
    ]
    return original_request.model_copy(update={"messages": repair_messages, "temperature": 0.0})

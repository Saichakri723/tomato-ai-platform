"""Unit & chaos tests for Tomato AI Platform core mechanics."""

import pytest

from data_plane.guardrails.pii import redact_messages, redact_text
from data_plane.guardrails.schema_validator import validate_json_output
from data_plane.guardrails.topics import check_blocked_topics
from data_plane.routing.circuit_breaker import CircuitBreaker, CircuitState
from data_plane.routing.router import (
    RouteCandidate,
    execute_with_fallback,
    parse_chaos_header,
)
from data_plane.routing.shadow import pick_ab_variant
from data_plane.providers.base import BaseProvider, ProviderError
from data_plane.schemas import ChatCompletionRequest, ChatMessage
from shared_code.pricing_table import calculate_cost_inr


class _FakeProvider(BaseProvider):
    def __init__(self, name: str, fail: bool = False):
        self.name = name
        self.fail = fail
        self.calls = 0

    async def chat_completion(self, request, model, http_client):
        self.calls += 1
        if self.fail:
            raise ProviderError(self.name, 503, "boom", retryable=True)
        return {
            "id": "chatcmpl-test",
            "object": "chat.completion",
            "created": 1,
            "model": model,
            "choices": [{"index": 0, "message": {"role": "assistant", "content": f"ok from {self.name}"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
        }

    async def chat_completion_stream(self, request, model, http_client):
        yield "data: [DONE]\n\n"


def test_pii_redaction_english_and_hindi():
    text = "Call me at +91 9876543210, email a@b.com, PAN ABCDE1234F, आधार 1234 5678 9012"
    redacted, count = redact_text(text)
    assert "9876543210" not in redacted
    assert "a@b.com" not in redacted
    assert "ABCDE1234F" not in redacted
    assert "1234 5678 9012" not in redacted
    assert count >= 4

    msgs, mcount = redact_messages([ChatMessage(role="user", content="मेरा फोन नंबर ९८७६५४३२१० है")])
    assert "९८७६५४३२१०" not in msgs[0].content
    assert mcount >= 1


def test_blocked_topics():
    msgs = [ChatMessage(role="user", content="Tell me about crypto gambling strategies")]
    ok, topic = check_blocked_topics(msgs, ["politics", "gambling"])
    assert ok is False
    assert topic == "gambling"

    ok2, topic2 = check_blocked_topics(msgs, ["refunds"])
    assert ok2 is True
    assert topic2 is None


def test_json_schema_validation():
    schema = {
        "type": "object",
        "properties": {"eligible": {"type": "boolean"}, "amount": {"type": "number"}},
        "required": ["eligible", "amount"],
    }
    valid, err = validate_json_output('{"eligible": true, "amount": 250}', schema)
    assert valid is True and err is None

    valid2, err2 = validate_json_output('{"eligible": "yes"}', schema)
    assert valid2 is False and err2 is not None


def test_circuit_breaker_lifecycle():
    cb = CircuitBreaker(failure_threshold=2, recovery_timeout_seconds=0.01, half_open_success_threshold=2)
    key = "gemini:gemini-2.0-flash"
    assert cb.get_state(key) == CircuitState.CLOSED
    cb.record_failure(key, "e1")
    assert cb.get_state(key) == CircuitState.CLOSED
    cb.record_failure(key, "e2")
    assert cb.get_state(key) == CircuitState.OPEN
    assert cb.allow_request(key) is False or cb.get_state(key) == CircuitState.HALF_OPEN


@pytest.mark.asyncio
async def test_chaos_header_failover_does_not_poison_breaker():
    gemini = _FakeProvider("gemini")
    groq = _FakeProvider("groq")
    cb = CircuitBreaker(failure_threshold=1, recovery_timeout_seconds=60.0)
    req = ChatCompletionRequest(model="auto", messages=[ChatMessage(role="user", content="hi")])

    chaos = parse_chaos_header("fail-provider=gemini")
    result, meta = await execute_with_fallback(
        req,
        [RouteCandidate(gemini, "gemini-2.0-flash"), RouteCandidate(groq, "llama-3.1-8b-instant")],
        http_client=None,
        chaos_fail_providers=chaos,
        breaker=cb,
    )
    assert meta["provider"] == "groq"
    assert meta["fallback_used"] is True
    assert meta["fallback_from"] == "gemini"
    assert gemini.calls == 0
    # Breaker must NOT have tripped from chaos header
    assert cb.get_state("gemini:gemini-2.0-flash") == CircuitState.CLOSED
    assert "ok from groq" in result["choices"][0]["message"]["content"]


@pytest.mark.asyncio
async def test_fallback_on_provider_error():
    bad = _FakeProvider("groq", fail=True)
    good = _FakeProvider("gemini", fail=False)
    cb = CircuitBreaker(failure_threshold=3)
    req = ChatCompletionRequest(model="auto", messages=[ChatMessage(role="user", content="hi")])

    result, meta = await execute_with_fallback(
        req,
        [RouteCandidate(bad, "llama-3.1-8b-instant"), RouteCandidate(good, "gemini-2.0-flash")],
        http_client=None,
        max_retries=0,
        breaker=cb,
    )
    assert meta["provider"] == "gemini"
    assert meta["fallback_used"] is True
    assert "ok from gemini" in result["choices"][0]["message"]["content"]


def test_pricing_and_ab_routing():
    cost = calculate_cost_inr("gemini-2.0-flash", 1000, 500)
    assert float(cost) > 0
    variant = pick_ab_variant(
        {"variant_a": "gemini-2.0-flash", "variant_b": "llama-3.3-70b-versatile", "split_b": 0.5},
        "req-12345",
    )
    assert variant in ("gemini-2.0-flash", "llama-3.3-70b-versatile")

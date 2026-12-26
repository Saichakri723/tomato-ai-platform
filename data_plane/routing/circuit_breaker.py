"""Per-(provider, model) circuit breaker for resilient LLM routing.

State machine:
    CLOSED    -> traffic flows; trips OPEN when failures >= threshold inside window.
    OPEN      -> fast-fail (0ms skip) until recovery_timeout expires -> HALF_OPEN.
    HALF_OPEN -> allows a single probe; consecutive successes -> CLOSED, any failure -> OPEN.

Chaos header rule:
    Simulated failures from `X-Tomato-Chaos: fail-provider=<name>` must NEVER call
    `record_failure()`, so one chaos test never poisons unrelated traffic.
"""

from dataclasses import dataclass, field
from enum import Enum
import time
from typing import Any


class CircuitState(str, Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass
class _Entry:
    state: CircuitState = CircuitState.CLOSED
    failure_count: int = 0
    window_started_at: float = field(default_factory=time.monotonic)
    opened_at: float = 0.0
    half_open_successes: int = 0
    half_open_in_flight: bool = False
    last_error: str | None = None


class CircuitBreaker:
    """In-memory per-(provider, model) circuit breaker."""

    def __init__(
        self,
        failure_threshold: int = 5,
        recovery_timeout_seconds: float = 30.0,
        window_seconds: float = 30.0,
        half_open_success_threshold: int = 2,
    ) -> None:
        self.failure_threshold = failure_threshold
        self.recovery_timeout_seconds = recovery_timeout_seconds
        self.window_seconds = window_seconds
        self.half_open_success_threshold = half_open_success_threshold
        self._entries: dict[str, _Entry] = {}

    def _get(self, key: str) -> _Entry:
        if key not in self._entries:
            self._entries[key] = _Entry()
        return self._entries[key]

    def allow_request(self, key: str) -> bool:
        now = time.monotonic()
        entry = self._get(key)

        if entry.state == CircuitState.CLOSED:
            return True

        if entry.state == CircuitState.OPEN:
            if (now - entry.opened_at) >= self.recovery_timeout_seconds:
                entry.state = CircuitState.HALF_OPEN
                entry.half_open_successes = 0
                entry.half_open_in_flight = True
                return True
            return False

        # HALF_OPEN: allow one probe at a time
        if not entry.half_open_in_flight:
            entry.half_open_in_flight = True
            return True
        return False

    def record_success(self, key: str) -> None:
        entry = self._get(key)
        entry.last_error = None
        if entry.state == CircuitState.HALF_OPEN:
            entry.half_open_in_flight = False
            entry.half_open_successes += 1
            if entry.half_open_successes >= self.half_open_success_threshold:
                entry.state = CircuitState.CLOSED
                entry.failure_count = 0
                entry.half_open_successes = 0
                entry.window_started_at = time.monotonic()
        else:
            entry.failure_count = 0
            entry.window_started_at = time.monotonic()

    def record_failure(self, key: str, error: str | None = None) -> None:
        now = time.monotonic()
        entry = self._get(key)
        entry.last_error = error

        if entry.state == CircuitState.HALF_OPEN:
            entry.state = CircuitState.OPEN
            entry.opened_at = now
            entry.half_open_successes = 0
            entry.half_open_in_flight = False
            return

        if entry.state == CircuitState.CLOSED:
            if (now - entry.window_started_at) > self.window_seconds:
                entry.window_started_at = now
                entry.failure_count = 0
            entry.failure_count += 1
            if entry.failure_count >= self.failure_threshold:
                entry.state = CircuitState.OPEN
                entry.opened_at = now

    def get_state(self, key: str) -> CircuitState:
        return self._get(key).state

    def get_status(self) -> dict[str, dict[str, Any]]:
        now = time.monotonic()
        out: dict[str, dict[str, Any]] = {}
        for key, entry in self._entries.items():
            retry_in = 0.0
            if entry.state == CircuitState.OPEN:
                retry_in = max(0.0, self.recovery_timeout_seconds - (now - entry.opened_at))
            out[key] = {
                "state": entry.state.value,
                "failure_count": entry.failure_count,
                "half_open_successes": entry.half_open_successes,
                "retry_in_seconds": round(retry_in, 2),
                "last_error": entry.last_error,
            }
        return out

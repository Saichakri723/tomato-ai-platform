"""Typed configuration loaded once from `.env` across all Tomato services."""

from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Postgres & Redis
    database_url: str = "postgresql://tomato:tomato_dev_pass@localhost:5432/tomato_ai"
    redis_url: str = "redis://localhost:6379/0"

    # LLM Providers
    gemini_api_key: str = ""
    groq_api_key: str = ""

    # Provider endpoints (overridden by the load test to point at a mock)
    groq_api_base: str = "https://api.groq.com/openai/v1"
    gemini_api_base: str = "https://generativelanguage.googleapis.com/v1beta"

    # Semantic cache (Redis)
    semantic_cache_threshold: float = 0.92
    semantic_cache_ttl_seconds: int = 3600

    # Eval hooks flag (enables /api/eval/team and /api/eval/providers)
    eval_hooks_enabled: bool = False

    # Async trace pipeline (Redis Streams)
    trace_stream_name: str = "tomato:traces"
    trace_consumer_group: str = "tomato-trace-workers"

    # Service URLs & admin key
    gateway_base_url: str = "http://localhost:8000"
    control_plane_base_url: str = "http://localhost:8001"
    admin_api_key: str = "change-me-admin-secret"

    # Routing & circuit breaker defaults
    provider_timeout_seconds: float = 30.0
    provider_max_retries: int = 2
    cb_failure_threshold: int = 5
    cb_recovery_timeout_seconds: float = 30.0


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return a cached Settings singleton so `.env` is parsed once per process."""
    return Settings()

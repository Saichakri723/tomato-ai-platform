"""FastAPI entrypoint for the Tomato AI Gateway / data plane (port 8000).

Handles `POST /v1/chat/completions` with a shared HTTP client pool and lightweight
startup/shutdown hooks. Trace writes are offloaded to Redis Streams so this process
never blocks on Postgres writes during request handling.
"""

from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI

from control_plane.routes import eval_hooks
from data_plane.routes import chat
from shared_code.config import get_settings
from shared_code.db_connection import (
    check_postgres_health,
    check_redis_health,
    close_pg_pool,
    close_redis,
    init_pg_pool,
    init_redis,
)

@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    timeout_seconds = getattr(settings, "provider_timeout_seconds", 30.0)

    # Startup: initialize DB/Redis pools and a shared HTTPX client for connection pooling
    await init_pg_pool()
    await init_redis()
    app.state.http_client = httpx.AsyncClient(
        timeout=httpx.Timeout(timeout_seconds, connect=5.0),
        limits=httpx.Limits(max_connections=200, max_keepalive_connections=50),
    )

    yield

    # Shutdown: close HTTPX client, Redis, and Postgres pools cleanly
    await app.state.http_client.aclose()
    await close_redis()
    await close_pg_pool()

app = FastAPI(title="Tomato AI Gateway", lifespan=lifespan)

@app.get("/health")
async def get_health():
    pg_healthy = await check_postgres_health()
    redis_healthy = await check_redis_health()
    status = "ok" if (pg_healthy and redis_healthy) else "degraded"

    return {
        "status": status,
        "postgres": pg_healthy,
        "redis": redis_healthy,
    }

app.include_router(chat.router)

# The automated tests call the eval hooks on the same base URL as the gateway.
if get_settings().eval_hooks_enabled:
    app.include_router(eval_hooks.router)

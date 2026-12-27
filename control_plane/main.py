"""FastAPI entrypoint for the Tomato AI Control Plane (port 8001)."""

from contextlib import asynccontextmanager

from fastapi import FastAPI

from control_plane.auth import require_admin
from mcp_server import mcp
from control_plane.routes import (
    admin_dashboard,
    analytics,
    api_keys,
    budgets,
    eval_hooks,
    evals,
    policies,
    prompts,
    teams,
)
from shared_code.config import get_settings
from shared_code.db_connection import (
    check_postgres_health,
    check_redis_health,
    close_pg_pool,
    close_redis,
    ensure_schema_initialized,
    init_pg_pool,
    init_redis,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Open shared DB/Redis pools once on startup and close cleanly on shutdown."""
    await init_pg_pool()
    await ensure_schema_initialized()
    await init_redis()
    try:
        async with mcp.session_manager.run():
            yield
    finally:
        await close_redis()
        await close_pg_pool()


app = FastAPI(title="Tomato AI Control Plane", lifespan=lifespan)
app.middleware("http")(require_admin)


@app.get("/health")
async def health():
    """Readiness check verifying both Postgres and Redis connectivity."""
    pg_ok = await check_postgres_health()
    redis_ok = await check_redis_health()
    return {
        "status": "ok" if (pg_ok and redis_ok) else "degraded",
        "postgres": pg_ok,
        "redis": redis_ok,
    }


app.include_router(teams.router)
app.include_router(api_keys.router)
app.include_router(budgets.router)
app.include_router(policies.router)
app.include_router(prompts.router)
app.include_router(evals.router)
app.include_router(analytics.router)
app.include_router(admin_dashboard.router)

if get_settings().eval_hooks_enabled:
    app.include_router(eval_hooks.router)

# Mounted last so it only receives paths no router claimed (it serves /mcp).
app.mount("/", mcp.streamable_http_app())

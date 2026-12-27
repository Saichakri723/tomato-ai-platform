"""Password protection for the Control Plane, keyed on `ADMIN_API_KEY`.

Browsers get an HTTP Basic prompt (any username, the key as password).
Scripts send `Authorization: Bearer <key>`. Only `/health` is open, plus the
`/api/eval/*` test hooks while `EVAL_HOOKS_ENABLED=true`.
"""

import base64
import binascii
import os
import secrets

from fastapi import Request
from fastapi.responses import JSONResponse

from shared_code.config import get_settings

OPEN_PATHS = {"/health"}
DEFAULT_KEYS = {"", "change-me-admin-secret"}


def _supplied_key(header: str) -> str:
    scheme, _, value = header.partition(" ")
    if scheme.lower() == "bearer":
        return value.strip()
    if scheme.lower() == "basic":
        try:
            return base64.b64decode(value, validate=True).decode().partition(":")[2]
        except (binascii.Error, UnicodeDecodeError):
            return ""
    return ""


async def require_admin(request: Request, call_next):
    path = request.url.path
    if path in OPEN_PATHS or (path.startswith("/api/eval/") and get_settings().eval_hooks_enabled):
        return await call_next(request)

    key = get_settings().admin_api_key
    if key in DEFAULT_KEYS and os.getenv("RAILWAY_ENVIRONMENT_ID"):
        return JSONResponse({"detail": "Set ADMIN_API_KEY to a private value"}, status_code=503)

    supplied = _supplied_key(request.headers.get("authorization", ""))
    if not key or not secrets.compare_digest(supplied.encode(), key.encode()):
        return JSONResponse(
            {"detail": "Admin key required"},
            status_code=401,
            headers={"WWW-Authenticate": 'Basic realm="Tomato AI Admin"'},
        )
    return await call_next(request)

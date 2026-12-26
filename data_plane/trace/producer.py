"""Non-blocking Redis Streams trace producer called at the end of the hot path."""

import json
from typing import Any

from shared_code.config import get_settings
from shared_code.db_connection import get_redis


async def emit_trace(event: dict[str, Any]) -> None:
    """Push a single trace event onto Redis Streams via XADD.

    Fire-and-forget safe: errors are swallowed so a Redis hiccup or crashed
    trace worker NEVER fails a live LLM request.
    """
    try:
        redis = get_redis()
        stream_name = get_settings().trace_stream_name
        await redis.xadd(
            stream_name,
            {"payload": json.dumps(event, default=str)},
            maxlen=50000,
            approximate=True,
        )
    except Exception:
        return

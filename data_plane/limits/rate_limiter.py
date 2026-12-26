"""Redis sliding-window RPM rate limiter per API key."""

import time
import uuid

from shared_code.db_connection import get_redis


async def check_rate_limit(api_key_id: str, rpm_limit: int) -> tuple[bool, int]:
    """Check and record a request in a 60s Redis sliding window.

    Returns:
        (allowed, retry_after_seconds)
    """
    if rpm_limit <= 0:
        return False, 60

    redis = get_redis()
    now = time.time()
    window_start = now - 60.0
    key = f"rl:key:{api_key_id}"
    member = f"{now}:{uuid.uuid4().hex[:8]}"

    pipe = redis.pipeline(transaction=True)
    pipe.zremrangebyscore(key, 0, window_start)
    pipe.zcard(key)
    results = await pipe.execute()
    current_count = int(results[1])

    if current_count >= rpm_limit:
        oldest = await redis.zrange(key, 0, 0, withscores=True)
        if oldest:
            retry_after = max(1, int(60 - (now - float(oldest[0][1]))))
        else:
            retry_after = 60
        return False, retry_after

    pipe2 = redis.pipeline(transaction=True)
    pipe2.zadd(key, {member: now})
    pipe2.expire(key, 65)
    await pipe2.execute()
    return True, 0

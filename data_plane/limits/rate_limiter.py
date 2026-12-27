"""Redis sliding-window RPM rate limiter per API key."""

import time
import uuid

from shared_code.db_connection import get_redis

# Check and record in one script, so parallel requests can't all pass the same count.
_SLIDING_WINDOW = """
redis.call('ZREMRANGEBYSCORE', KEYS[1], 0, ARGV[1] - 60)
if redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[2]) then
  local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
  return {0, math.max(1, math.ceil(60 - (ARGV[1] - tonumber(oldest[2]))))}
end
redis.call('ZADD', KEYS[1], ARGV[1], ARGV[3])
redis.call('EXPIRE', KEYS[1], 65)
return {1, 0}
"""


async def check_rate_limit(api_key_id: str, rpm_limit: int) -> tuple[bool, int]:
    """Check and record a request in a 60s Redis sliding window.

    Returns:
        (allowed, retry_after_seconds)
    """
    if rpm_limit <= 0:
        return False, 60

    allowed, retry_after = await get_redis().eval(
        _SLIDING_WINDOW,
        1,
        f"rl:key:{api_key_id}",
        time.time(),
        rpm_limit,
        uuid.uuid4().hex,
    )
    return bool(allowed), int(retry_after)

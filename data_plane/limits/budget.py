"""Per-team INR and token budget enforcement backed by Redis."""

from decimal import Decimal

from shared_code.db_connection import get_redis


def _spent_key(team_id: str) -> str:
    return f"budget:spent_inr:{team_id}"


def _tokens_key(team_id: str) -> str:
    return f"budget:tokens_used:{team_id}"


async def check_budget(
    team_id: str,
    budget_inr: Decimal,
    db_spent_inr: Decimal,
    token_budget: int | None = None,
    db_tokens_used: int = 0,
) -> tuple[bool, str | None]:
    """Pre-flight budget check on the hot path using Redis (seeded from Postgres on miss).

    Returns:
        (allowed, reason_if_blocked)
    """
    redis = get_redis()

    raw_spent = await redis.get(_spent_key(team_id))
    if raw_spent is None:
        spent_inr = float(db_spent_inr)
        await redis.set(_spent_key(team_id), str(spent_inr), ex=3600)
    else:
        spent_inr = float(raw_spent)

    if spent_inr >= float(budget_inr):
        return (
            False,
            f"Team INR budget exhausted (spent Rs.{spent_inr:.4f} / limit Rs.{float(budget_inr):.4f}).",
        )

    if token_budget is not None:
        raw_tokens = await redis.get(_tokens_key(team_id))
        if raw_tokens is None:
            tokens_used = int(db_tokens_used)
            await redis.set(_tokens_key(team_id), str(tokens_used), ex=3600)
        else:
            tokens_used = int(raw_tokens)

        if tokens_used >= int(token_budget):
            return (
                False,
                f"Team token budget exhausted ({tokens_used} / {token_budget} tokens).",
            )

    return True, None


async def record_usage_in_redis(team_id: str, cost_inr: float, total_tokens: int) -> None:
    """Atomically increment Redis spend/token counters (called by async trace worker)."""
    redis = get_redis()
    pipe = redis.pipeline(transaction=True)
    if cost_inr > 0:
        pipe.incrbyfloat(_spent_key(team_id), float(cost_inr))
        pipe.expire(_spent_key(team_id), 3600)
    if total_tokens > 0:
        pipe.incrby(_tokens_key(team_id), int(total_tokens))
        pipe.expire(_tokens_key(team_id), 3600)
    await pipe.execute()

"""Async trace worker: drains Redis Streams into Postgres in batches.

Runs as a standalone process so killing or restarting this worker NEVER impacts
live gateway requests. Drains any backlog automatically on restart.
"""

import asyncio
import json
import os
import signal
from decimal import Decimal
from typing import Any

import asyncpg

from data_plane.limits.budget import record_usage_in_redis
from eval_runner import run_pending_evals
from shared_code.config import get_settings
from shared_code.db_connection import (
    close_pg_pool,
    close_redis,
    ensure_schema_initialized,
    get_pg_conn,
    get_redis,
    init_pg_pool,
    init_redis,
)

BATCH_SIZE = 50
BLOCK_MS = 2000


async def _ensure_consumer_group(stream: str, group: str) -> None:
    redis = get_redis()
    try:
        await redis.xgroup_create(stream, group, id="0", mkstream=True)
    except Exception as exc:
        if "BUSYGROUP" not in str(exc):
            raise


async def _flush_batch(events: list[dict[str, Any]]) -> None:
    if not events:
        return

    trace_rows = []
    team_deltas: dict[str, tuple[Decimal, int]] = {}

    for ev in events:
        cost = Decimal(str(ev.get("cost_inr", 0.0)))
        prompt_tokens = int(ev.get("prompt_tokens", 0))
        completion_tokens = int(ev.get("completion_tokens", 0))
        total_tokens = int(ev.get("total_tokens", prompt_tokens + completion_tokens))

        trace_rows.append(
            (
                ev.get("request_id", ""),
                ev.get("team_id") or None,
                ev.get("api_key_id") or None,
                ev.get("prompt_version_id") or None,
                ev.get("requested_model", "auto"),
                ev.get("routed_model"),
                ev.get("provider"),
                ev.get("routing_policy"),
                prompt_tokens,
                completion_tokens,
                total_tokens,
                cost,
                int(ev.get("latency_ms", 0)),
                ev.get("ttft_ms"),
                bool(ev.get("cache_hit", False)),
                bool(ev.get("fallback_used", False)),
                ev.get("fallback_from"),
                int(ev.get("pii_redacted_count", 0)),
                bool(ev.get("schema_repaired", False)),
                ev.get("shadow_model"),
                int(ev.get("status_code", 200)),
                ev.get("error_type"),
                ev.get("redacted_prompt_preview"),
                ev.get("ab_variant"),
            )
        )

        tid = ev.get("team_id")
        if tid and (cost > 0 or total_tokens > 0):
            prev_cost, prev_tokens = team_deltas.get(tid, (Decimal("0"), 0))
            team_deltas[tid] = (prev_cost + cost, prev_tokens + total_tokens)

    async with get_pg_conn() as conn:
        async with conn.transaction():
            await conn.executemany(
                """
                INSERT INTO traces (
                    request_id, team_id, api_key_id, prompt_version_id,
                    requested_model, routed_model, provider, routing_policy,
                    prompt_tokens, completion_tokens, total_tokens, cost_inr,
                    latency_ms, ttft_ms, cache_hit, fallback_used, fallback_from,
                    pii_redacted_count, schema_repaired, shadow_model,
                    status_code, error_type, redacted_prompt_preview, ab_variant
                )
                VALUES (
                    $1, $2::uuid, $3::uuid, $4::uuid,
                    $5, $6, $7, $8,
                    $9, $10, $11, $12,
                    $13, $14, $15, $16, $17,
                    $18, $19, $20,
                    $21, $22, $23, $24
                )
                """,
                trace_rows,
            )

            for tid, (delta_cost, delta_tokens) in team_deltas.items():
                await conn.execute(
                    """
                    UPDATE teams
                    SET spent_inr = spent_inr + $1,
                        tokens_used = tokens_used + $2,
                        updated_at = NOW()
                    WHERE id = $3::uuid
                    """,
                    delta_cost,
                    delta_tokens,
                    tid,
                )

    for tid, (delta_cost, delta_tokens) in team_deltas.items():
        await record_usage_in_redis(tid, float(delta_cost), delta_tokens)


async def _process(stream: str, group: str, entries: list) -> None:
    """Write entries to Postgres, then ack. One bad event can't sink its batch."""
    msg_ids: list[str] = []
    events: list[dict[str, Any]] = []
    for msg_id, fields in entries:
        msg_ids.append(msg_id)
        try:
            events.append(json.loads((fields or {})["payload"]))
        except (KeyError, json.JSONDecodeError):
            pass

    try:
        await _flush_batch(events)
    except (asyncpg.DataError, asyncpg.IntegrityConstraintViolationError, ValueError, ArithmeticError):
        for event in events:
            try:
                await _flush_batch([event])
            except (asyncpg.DataError, asyncpg.IntegrityConstraintViolationError, ValueError, ArithmeticError) as exc:
                print(f"[trace_worker] Dropped bad event {event.get('request_id')}: {exc}")
    # Any other error (database down) leaves the entries pending for a retry.
    if msg_ids:
        await get_redis().xack(stream, group, *msg_ids)


async def run_worker() -> None:
    settings = get_settings()
    stream = settings.trace_stream_name
    group = settings.trace_consumer_group
    consumer = f"worker-{os.getpid()}"

    await init_pg_pool()
    try:
        await ensure_schema_initialized()
    except Exception as exc:  # the control plane may be applying it right now
        print(f"[trace_worker] Schema check skipped: {exc}")
    await init_redis()
    await _ensure_consumer_group(stream, group)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    # Eval runs are background jobs; they share this process but not the trace loop.
    eval_task = asyncio.create_task(run_pending_evals())

    print(f"[trace_worker] Listening on stream={stream} group={group} consumer={consumer}")
    redis = get_redis()

    try:
        while not stop_event.is_set():
            try:
                # Retry batches an earlier worker read but never finished.
                claimed = await redis.xautoclaim(stream, group, consumer, min_idle_time=30000, count=BATCH_SIZE)
                if claimed[1]:
                    await _process(stream, group, claimed[1])
                messages = await redis.xreadgroup(
                    groupname=group,
                    consumername=consumer,
                    streams={stream: ">"},
                    count=BATCH_SIZE,
                    block=BLOCK_MS,
                )
                for _stream_name, entries in messages or []:
                    await _process(stream, group, entries)
            except Exception as exc:
                print(f"[trace_worker] Error processing batch: {exc}")
                await asyncio.sleep(1.0)
    finally:
        eval_task.cancel()
        await close_redis()
        await close_pg_pool()
        print("[trace_worker] Shutdown complete.")


if __name__ == "__main__":
    asyncio.run(run_worker())

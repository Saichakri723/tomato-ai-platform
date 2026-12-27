# Tomato AI Platform

Internal OpenAI-compatible LLM gateway built for 40 product teams on **FastAPI**, **Gemini**, **Groq**, **Pinecone**, **Postgres**, and **Redis**.

## Architecture

```
Teams / Refund Agent
        │  POST /v1/chat/completions (Bearer key, SSE, tools, X-Tomato-Chaos)
        ▼
┌────────────────────────────── data_plane (port 8000) ──────────────────────────────┐
│ Auth (Redis cache) → RPM Limit → INR Budget → PII Redaction (EN + Hindi)           │
│ → Blocked Topics → Semantic Cache (Pinecone, team-isolated) → Router/Breaker/      │
│ Fallback → JSON Schema Repair (1 retry) → XADD Redis Streams (hot path ends here)  │
└────────────────────────────────────────────────────────────────────────────────────┘
        │                                     │
        ▼ (non-blocking)                      ▼ (background)
 async_trace_worker.py                  shadow.py
        │
        ▼
   Postgres ◄── control_plane (port 8001) + /admin Dashboard + /api/eval/* Hooks
        ▲
   eval_runner.py   ·   mcp_server.py   ·   refund_agent.py
```

## Capabilities

- **Gateway:** OpenAI-compatible `POST /v1/chat/completions` with streaming (SSE), tool calls, and per-team API keys across **Gemini** and **Groq**.
- **Routing & Resilience:** `cheapest`, `fastest`, `best_quality` policies (`model: "auto"` routes by team policy), retries with exponential backoff + jitter, cross-provider fallback, per-`(provider, model)` circuit breaker (`CLOSED → OPEN → HALF_OPEN → CLOSED`), and per-request `X-Tomato-Chaos: fail-provider=<name>` hook (does not trip the global breaker).
- **Budgets & Limits:** Redis sliding-window RPM rate limits per key, pre-flight INR & token budget checks, `429` responses with `Retry-After`, and a shared INR pricing table.
- **Semantic Cache:** Pinecone-backed cache isolated by `namespace=team_id`, bypassed for tools/streaming/high temperature, entity-signature guard (prevents cross-order wrong answers), configurable threshold & TTL, fail-open on errors, hit/miss counters in Redis.
- **Guardrails:** PII redaction for phone, email, Aadhaar, and PAN (English + Hindi Devanagari) before provider calls and logs, per-team blocked-topics checks, and JSON-schema output validation with 1 automatic repair retry.
- **Prompt Registry & Evals:** Versioned prompts with `{{variables}}`, zero-deploy promotion (`active_version_id` update + Redis invalidation), and a background eval runner comparing prompt versions across models.
- **Observability & Admin UI:** Non-blocking Redis Streams → Postgres batch worker, `/api/analytics/*` (p50, p95, error rate, fallback rate, cache hit rate, spend by team), and `/admin` dashboard.
- **Reference Agent & MCP Server:** Tool-calling refund agent (`get_order`, `check_refund_eligibility`, `issue_refund`) talking only through the gateway, plus a read-only MCP server (`mcp_server.py`) for querying platform health, spend, team budgets, and shadow reports.

## Quickstart

```bash
cp .env.example .env            # Fill GEMINI_API_KEY, GROQ_API_KEY, PINECONE_API_KEY
docker compose up -d            # Starts Postgres 16 + Redis 7 and loads shared_code/schema.sql
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

Start the services (separate terminals):

```bash
uvicorn data_plane.main:app --port 8000 --reload
uvicorn control_plane.main:app --port 8001 --reload
python async_trace_worker.py
```

Open the Admin Dashboard at **http://localhost:8001/admin**.
With `EVAL_HOOKS_ENABLED=true`, `/api/eval/*` is served without a key on both the Gateway and the Control Plane.
Everything else on the Control Plane except `/health` needs `ADMIN_API_KEY`: type it as the password in the browser prompt (any username), or send `Authorization: Bearer <key>`.

## Eval Hooks (`EVAL_HOOKS_ENABLED=true`)

- `POST /api/eval/team` — body `{"rpm", "budget_inr", "blocked_topics"}` (all optional) → `{"api_key": "..."}`
- `GET /api/eval/providers` → `{"providers": ["gemini", "groq"]}`
- Chaos header: `X-Tomato-Chaos: fail-provider=gemini` (or `groq`)

## Running Tests & Benchmarks

### Unit & Chaos Tests
```powershell
python -m pytest tests/test_core.py -v
```

### Load Test & Overhead Benchmark (50 Concurrent SSE Streams)

| Benchmark | Concurrency | Succeeded | TTFT p50 | TTFT p95 | Total p50 | Total p95 | Notes |
|---|---|---|---|---|---|---|---|
| **Mock upstream (`tests/benchmark_overhead.py`)** | 50 | **50 / 50** | 257.46 ms | 282.89 ms | 257.59 ms | 283.02 ms | Single-process `ASGITransport` burst (all 50 share 1 Python event loop; ~5 ms avg per-request CPU/middleware overhead, provider time excluded) |
| **Live upstream (`tests/load_test.py`)** | 50 | **10 / 50** | 2041.68 ms | 2569.67 ms | 2458.45 ms | 2872.80 ms | Remaining 40 hit Groq free-tier `429` rate limits (`openai/gpt-oss-20b`), confirming retry + fallback handling under load |

```powershell
# Pure gateway overhead (no external LLM calls)
python -m tests.benchmark_overhead

# Live provider SSE load test
$env:LOAD_TEST_API_KEY="tm_..."
python tests/load_test.py

# End-to-end eval demo (prompt v1 vs v2 across Gemini & Groq + zero-deploy promote)
python -m tests.run_eval_demo
```

## Key Design Notes

1. **Where the hot path ends:** Immediately after the gateway writes the response or final SSE chunk and pushes a non-blocking `XADD` to Redis Streams. DB inserts, spend updates, and dashboard aggregations run asynchronously in `async_trace_worker.py`.
2. **How the circuit breaker opens/closes:** Trips `CLOSED → OPEN` after `CB_FAILURE_THRESHOLD` failures inside the window; transitions `OPEN → HALF_OPEN` after cooldown to allow 1 probe; closes after consecutive successes or reopens immediately on probe failure. Chaos header failures bypass `record_failure()`.
3. **How wrong cache answers are prevented:** Hard per-team Pinecone namespace isolation, skip tools/streaming/`temperature > 0.3`, filter by `system_hash` + extracted `entity_sig` (order IDs/numbers), strict similarity threshold + TTL.
4. **What breaks first at 10x traffic:** Synchronous embedding API latency for semantic cache and unbatched Postgres trace writes — mitigated via fail-open cache timeouts, connection pooling (`httpx.Limits`), Redis Streams buffering, and batched `executemany` inserts.

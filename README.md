# Tomato AI Platform

Internal OpenAI-compatible LLM gateway built for 40 product teams on **FastAPI**, **Gemini**, **Groq**, **Postgres**, and **Redis**.

## Architecture

```
Teams / Refund Agent
        │  POST /v1/chat/completions (Bearer key, SSE, tools, X-Tomato-Chaos)
        ▼
┌────────────────────────────── data_plane (port 8000) ──────────────────────────────┐
│ Auth (Redis cache) → RPM Limit → INR Budget → PII Redaction (EN + Hindi)           │
│ → Blocked Topics → Semantic Cache (Redis, per team) → Router/Breaker/             │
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
- **Semantic Cache:** Redis store keyed per team. Identical questions hit directly; reworded ones match on `gemini-embedding-2` cosine similarity. Configurable threshold and TTL, hit/miss counters, errors count as a miss.
- **Guardrails:** PII redaction for phone, email, Aadhaar, and PAN (English + Hindi Devanagari) before provider calls and logs, per-team blocked-topics checks, and JSON-schema output validation with 1 automatic repair retry.
- **Prompt Registry & Evals:** Versioned prompts with `{{variables}}`, zero-deploy promotion (`active_version_id` update + Redis invalidation), and a background eval runner (inside the trace worker) comparing prompt versions across models. Call a promoted prompt with `{"prompt": {"name": "...", "variables": {...}}}`.
- **Observability & Admin UI:** Non-blocking Redis Streams → Postgres batch worker, `/api/analytics/*` (p50, p95, error rate, fallback rate, cache hit rate, spend by team), and `/admin` dashboard.
- **Reference Agent & MCP Server:** Tool-calling refund agent (`get_order`, `check_refund_eligibility`, `issue_refund`) talking only through the gateway, plus a read-only MCP server, hosted by the control plane at `/mcp` (send the admin key as a bearer token), for platform health, spend, team budgets, and shadow reports.
- **A/B and shadow:** `PUT /api/policies/{team_id}` with `ab_config` (`variant_a`, `variant_b`, `split_b`) or `shadow_model`; live results at `/api/analytics/ab-report` and `/api/analytics/shadow-report`.

## Quickstart

```bash
cp .env.example .env            # Fill GEMINI_API_KEY, GROQ_API_KEY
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

### Load Test (50 Concurrent SSE Streams)

`tests/benchmark_overhead.py` runs the real gateway (2 workers) with real Redis and Postgres: auth, rate limit, budget, PII redaction, blocked topics, routing and tracing all execute. Only the LLM is a mock with fixed timing, so provider time can be subtracted: overhead = through the gateway minus direct to the mock.

Measured on a 2-vCPU machine shared by the load generator, mock and gateway, 250 streams:

| | p50 overhead | p95 overhead | Target |
|---|---|---|---|
| Time to first token | 20.5 ms | 19.5 ms | p95 < 50 ms |
| Whole stream | 19.5 ms | 23.6 ms | p95 < 50 ms |

`tests/load_test.py` calls live providers. On free-tier keys most of 50 concurrent streams get `429` from the provider (Groq: 10 of 50 succeeded), and `gemini-3.8-flash` (the `best_quality` first choice) allows 5 requests a minute, after which the gateway falls back to Groq. Those are provider quotas, not gateway limits.

```bash
docker compose up -d
python -m tests.benchmark_overhead          # gateway overhead, mock provider

LOAD_TEST_API_KEY=tm_... python tests/load_test.py   # live providers
python -m tests.run_eval_demo               # v1 vs v2 x 2 models, then promote (needs the trace worker)
```

## Key Design Notes

1. **Where the hot path ends:** Immediately after the gateway writes the response or final SSE chunk and pushes a non-blocking `XADD` to Redis Streams. DB inserts, spend updates, and dashboard aggregations run asynchronously in `async_trace_worker.py`.
2. **How the circuit breaker opens/closes:** Trips `CLOSED → OPEN` after `CB_FAILURE_THRESHOLD` failures inside the window; transitions `OPEN → HALF_OPEN` after cooldown to allow 1 probe; closes after consecutive successes or reopens immediately on probe failure. Chaos header failures bypass `record_failure()`.
3. **How wrong cache answers are prevented:** Keys include the team id. A match also needs the same system prompt, earlier turns, model, output settings and numbers or order IDs. Tools, streams and `temperature > 0.3` are never cached. Without a real embedding only identical questions hit.
4. **What breaks first at 10x traffic:** Gateway CPU (add workers or replicas), then the single trace worker writing to Postgres; the Redis stream buffers but is capped at 50,000 events. A cache bucket is scanned linearly and capped at 200 entries. Circuit breaker and latency figures are per worker process.

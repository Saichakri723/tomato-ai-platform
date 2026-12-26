# Architecture

Tomato AI Platform is an internal OpenAI-compatible LLM gateway built to sit between ~40 product teams and upstream model providers (Gemini and Groq). It separates the latency-sensitive request path from management APIs, analytics, and database writes.

## High-Level Components

```text
Product Teams / refund_agent.py
            │
            │  POST /v1/chat/completions
            │  (Bearer key, SSE streaming, tool calls, X-Tomato-Chaos)
            ▼
┌────────────────────────────── data_plane (port 8000) ──────────────────────────────┐
│ 1. Auth (Redis cache → Postgres fallback)                                          │
│ 2. Sliding-window RPM rate limit (Redis)                                           │
│ 3. Pre-flight INR & token budget check (Redis, seeded from Postgres)               │
│ 4. PII redaction for English & Hindi Devanagari (before provider calls & logs)     │
│ 5. Per-team blocked-topics policy check                                            │
│ 6. Semantic cache lookup (Pinecone, team-isolated namespace, fail-open)            │
│ 7. Routing, retries with jitter, circuit breaker, cross-provider fallback          │
│ 8. JSON-schema output validation with 1 automatic repair retry                     │
│ 9. Non-blocking XADD trace emit to Redis Streams  ──► HOT PATH ENDS HERE           │
└────────────────────────────────────────────────────────────────────────────────────┘
            │                                             │
            ▼ (async consumer group)                      ▼ (fire-and-forget)
   async_trace_worker.py                               shadow.py
   (batches inserts + spend updates)                   (candidate model copy)
            │
            ▼
        Postgres ◄── control_plane (port 8001) + /admin UI + /api/eval/* hooks
            ▲
     eval_runner.py   ·   mcp_server.py   ·   refund_agent.py
```

## Service Breakdown

### 1. Data Plane (`data_plane/`, port 8000)
Handles live inference traffic on `POST /v1/chat/completions` and exposes breaker state on `GET /v1/health/breakers`.
- Uses a single shared `httpx.AsyncClient` with connection pooling initialized in FastAPI `lifespan`.
- Streams Server-Sent Events (SSE) by pulling the **first chunk before committing headers**, so upstream `429`/5xx errors still fail over cleanly to the backup provider.
- Never writes request traces directly to Postgres. It emits events to Redis Streams via `XADD` so a slow or restarted DB/worker cannot block user requests.

### 2. Control Plane (`control_plane/`, port 8001)
Manages teams, API keys, budgets, routing policies, versioned prompts, analytics, and the single-page admin dashboard served at `/admin`.
- Raw API keys (`tm_...`) are returned once on creation; Postgres stores only the SHA-256 hash and a short prefix.
- Updating a team's budget, routing policy, or blocked topics invalidates that team's cached `api_key:{key_hash}` entries in Redis via `invalidate_team_auth_cache()` so changes apply immediately.
- Prompt registry supports zero-deploy promotion by updating `prompts.active_version_id` and deleting cached active prompt keys from Redis.
- Eval hooks (`/api/eval/team` and `/api/eval/providers`) are mounted only when `EVAL_HOOKS_ENABLED=true`.

### 3. Async Trace Worker (`async_trace_worker.py`)
Standalone consumer reading from the Redis Stream (`tomato:traces`) in batches (`BATCH_SIZE = 50`).
- Inserts traces with `executemany` inside a single Postgres transaction and aggregates per-team INR/token spend deltas.
- Updates Redis spend/token counters afterward to keep pre-flight budget checks in sync.
- Can be stopped or restarted without dropping gateway traffic; pending events stay in the stream.

### 4. Supporting Components
- **Semantic Cache (`data_plane/cache/`)**: Uses Pinecone with strict `namespace = str(team_id)` isolation. Skips streaming, tool-calling, and high-temperature (`> 0.3`) requests. Matches `system_hash` and extracted `entity_sig` (order IDs/numbers) to avoid returning stale answers across different entities. Fails open on timeouts or Pinecone errors.
- **Guardrails (`data_plane/guardrails/`)**: Redacts phone numbers, emails, Aadhaar, and PAN (including Hindi Devanagari labels/numerals) before anything reaches an external LLM or trace log. Enforces per-team blocked topics and validates `json_schema` responses with at most one repair retry.
- **Routing & Resilience (`data_plane/routing/`)**: Supports `cheapest`, `fastest`, and `best_quality` policies when `model="auto"`. Each `(provider, model)` pair has its own circuit breaker (`CLOSED → OPEN → HALF_OPEN → CLOSED`). The per-request `X-Tomato-Chaos: fail-provider=<name>` header simulates failure without calling `record_failure()`, so chaos tests never trip the global breaker.
- **Eval Runner (`eval_runner.py`)**: Runs prompt versions across configured models through the live gateway so eval calls are traced and billed like normal traffic.
- **Reference Agent (`refund_agent.py`)**: Multi-turn tool-calling refund agent (`get_order`, `check_refund_eligibility`, `issue_refund`) that talks exclusively to the gateway.
- **MCP Server (`mcp_server.py`)**: Read-only `FastMCP` server exposing platform summary, top spending team, team budget status, breaker health, and shadow model comparison tools over the existing HTTP APIs.

## Data Model (`shared_code/schema.sql`)

| Table | Purpose |
|---|---|
| `teams` | Product & eval teams, INR/token budgets, routing policy, blocked topics, shadow/AB config |
| `api_keys` | Hashed API keys, prefix, per-key RPM limit, active flag |
| `prompts` / `prompt_versions` | Versioned prompt templates with `active_version_id` for zero-deploy promotion |
| `traces` | Redacted request metadata, token counts, INR cost, latency, TTFT, cache/fallback/PII flags |
| `eval_datasets` / `eval_runs` / `eval_results` | Prompt evaluation datasets, run summaries, and per-case results |
| `orders` | Mock orders table used by `refund_agent.py` |

## Failure Handling & Scaling Notes

- **What breaks first at 10x traffic:** Synchronous embedding calls for the semantic cache and unbatched Postgres trace writes. The cache already fails open with a short timeout, and traces are buffered through Redis Streams and batch-inserted.
- **Multi-instance caveat:** The circuit breaker is currently in-memory per gateway worker. Running multiple gateway replicas would benefit from moving breaker counters into Redis so instances share failure state.
- **Auth consistency:** Team updates invalidate `api_key:{key_hash}` entries immediately, while key TTL (60s) bounds staleness if a cache invalidation ever fails.
- **Budget accuracy:** Pre-flight checks read from Redis for low latency and are incremented asynchronously by the trace worker, so very fast concurrent bursts can slightly overshoot a hard budget cap by the in-flight requests.

-- Tomato AI Platform Postgres schema
-- Loaded on first container startup via docker-compose init mount.

CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- 1. Teams (product teams + eval test teams created by POST /api/eval/team)
CREATE TABLE IF NOT EXISTS teams (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name            TEXT NOT NULL,
    budget_inr      NUMERIC(12, 4) NOT NULL DEFAULT 1000.0000,
    spent_inr       NUMERIC(12, 4) NOT NULL DEFAULT 0.0000,
    token_budget    BIGINT,
    tokens_used     BIGINT NOT NULL DEFAULT 0,
    default_policy  TEXT NOT NULL DEFAULT 'cheapest'
                    CHECK (default_policy IN ('cheapest', 'fastest', 'best_quality')),
    blocked_topics  JSONB NOT NULL DEFAULT '[]'::jsonb,
    shadow_model    TEXT,
    ab_config       JSONB,
    is_eval         BOOLEAN NOT NULL DEFAULT FALSE,
    is_active       BOOLEAN NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. API Keys (raw key is shown ONCE at creation; only SHA-256 hash is stored)
CREATE TABLE IF NOT EXISTS api_keys (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    team_id         UUID NOT NULL REFERENCES teams(id) ON DELETE CASCADE,
    name            TEXT NOT NULL DEFAULT 'default',
    key_hash        TEXT NOT NULL UNIQUE,
    key_prefix      TEXT NOT NULL,
    rpm_limit       INT NOT NULL DEFAULT 60,
    is_active       BOOLEAN NOT NULL DEFAULT TRUE,
    last_used_at    TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_api_keys_key_hash ON api_keys(key_hash);
CREATE INDEX IF NOT EXISTS idx_api_keys_team_id ON api_keys(team_id);

-- 3. Prompt Registry (zero-deploy promotion via active_version_id)
CREATE TABLE IF NOT EXISTS prompts (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    team_id             UUID REFERENCES teams(id) ON DELETE CASCADE,
    name                TEXT NOT NULL,
    description         TEXT NOT NULL DEFAULT '',
    active_version_id   UUID,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (team_id, name)
);

CREATE TABLE IF NOT EXISTS prompt_versions (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    prompt_id           UUID NOT NULL REFERENCES prompts(id) ON DELETE CASCADE,
    version             INT NOT NULL,
    template            TEXT NOT NULL,
    required_variables  JSONB NOT NULL DEFAULT '[]'::jsonb,
    notes               TEXT NOT NULL DEFAULT '',
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (prompt_id, version)
);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'fk_prompts_active_version'
    ) THEN
        ALTER TABLE prompts
            ADD CONSTRAINT fk_prompts_active_version
            FOREIGN KEY (active_version_id) REFERENCES prompt_versions(id)
            ON DELETE SET NULL;
    END IF;
END $$;

-- 4. Async Request Traces (written off the hot path by async_trace_worker.py)
CREATE TABLE IF NOT EXISTS traces (
    id                      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    request_id              TEXT NOT NULL,
    team_id                 UUID REFERENCES teams(id) ON DELETE SET NULL,
    api_key_id              UUID REFERENCES api_keys(id) ON DELETE SET NULL,
    prompt_version_id       UUID REFERENCES prompt_versions(id) ON DELETE SET NULL,
    requested_model         TEXT NOT NULL,
    routed_model            TEXT,
    provider                TEXT,
    routing_policy          TEXT,
    prompt_tokens           INT NOT NULL DEFAULT 0,
    completion_tokens       INT NOT NULL DEFAULT 0,
    total_tokens            INT NOT NULL DEFAULT 0,
    cost_inr                NUMERIC(12, 6) NOT NULL DEFAULT 0.000000,
    latency_ms              INT NOT NULL DEFAULT 0,
    ttft_ms                 INT,
    cache_hit               BOOLEAN NOT NULL DEFAULT FALSE,
    fallback_used           BOOLEAN NOT NULL DEFAULT FALSE,
    fallback_from           TEXT,
    pii_redacted_count      INT NOT NULL DEFAULT 0,
    schema_repaired         BOOLEAN NOT NULL DEFAULT FALSE,
    shadow_model            TEXT,
    status_code             INT NOT NULL,
    error_type              TEXT,
    redacted_prompt_preview TEXT,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE traces ADD COLUMN IF NOT EXISTS ab_variant TEXT;

CREATE INDEX IF NOT EXISTS idx_traces_team_created ON traces(team_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_traces_created ON traces(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_traces_provider_status ON traces(provider, status_code);

-- 5. Evals (datasets, runs, and per-case results comparing v1 vs v2 across models)
CREATE TABLE IF NOT EXISTS eval_datasets (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    team_id     UUID REFERENCES teams(id) ON DELETE CASCADE,
    name        TEXT NOT NULL,
    cases       JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS eval_runs (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    dataset_id          UUID NOT NULL REFERENCES eval_datasets(id) ON DELETE CASCADE,
    status              TEXT NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending', 'running', 'completed', 'failed')),
    prompt_version_ids  JSONB NOT NULL DEFAULT '[]'::jsonb,
    models              JSONB NOT NULL DEFAULT '[]'::jsonb,
    summary             JSONB,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at        TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS eval_results (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id              UUID NOT NULL REFERENCES eval_runs(id) ON DELETE CASCADE,
    case_index          INT NOT NULL,
    prompt_version_id   UUID REFERENCES prompt_versions(id) ON DELETE SET NULL,
    model               TEXT NOT NULL,
    output              TEXT,
    accuracy_score      NUMERIC(5, 4),
    latency_ms          INT,
    cost_inr            NUMERIC(12, 6),
    error               TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_eval_results_run ON eval_results(run_id);

-- 6. Mock Orders DB (used by refund_agent.py)
CREATE TABLE IF NOT EXISTS orders (
    order_id        TEXT PRIMARY KEY,
    customer_name   TEXT NOT NULL,
    customer_phone  TEXT NOT NULL,
    customer_email  TEXT NOT NULL,
    item_name       TEXT NOT NULL,
    amount_inr      NUMERIC(10, 2) NOT NULL,
    status          TEXT NOT NULL DEFAULT 'delivered'
                    CHECK (status IN ('pending', 'delivered', 'refunded', 'cancelled')),
    delivered_at    TIMESTAMPTZ,
    refund_reason   TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

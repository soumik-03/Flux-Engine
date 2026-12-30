CREATE TABLE IF NOT EXISTS api_keys (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL,
    key_hash TEXT NOT NULL UNIQUE,
    rate_limit_per_min INTEGER NOT NULL DEFAULT 60,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS jobs (
    id UUID PRIMARY KEY,
    status TEXT NOT NULL CHECK (status IN ('queued', 'running', 'completed', 'failed')),
    pipeline TEXT NOT NULL,
    output_format TEXT NOT NULL CHECK (output_format IN ('jsonl', 'csv')),
    idempotency_key TEXT UNIQUE,
    input_path TEXT NOT NULL,
    clean_path TEXT NOT NULL,
    errors_path TEXT NOT NULL,
    total_rows BIGINT,
    clean_rows BIGINT,
    chunks_emitted BIGINT,
    duplicate_rows BIGINT,
    invalid_rows BIGINT,
    wall_ms DOUBLE PRECISION,
    rows_per_sec DOUBLE PRECISION,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs (status);
CREATE INDEX IF NOT EXISTS idx_jobs_created_at ON jobs (created_at DESC);

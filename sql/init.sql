CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS schema_snapshots (
    id bigserial PRIMARY KEY,
    source text NOT NULL,
    columns jsonb NOT NULL,
    captured_at timestamptz DEFAULT now()
);

CREATE TABLE IF NOT EXISTS runbook_chunks (
    id bigserial PRIMARY KEY,
    source text NOT NULL,
    content text NOT NULL,
    embedding vector(1536),
    tsv tsvector GENERATED ALWAYS AS (to_tsvector('english', content)) STORED
);

CREATE INDEX IF NOT EXISTS idx_runbook_chunks_tsv
    ON runbook_chunks USING gin (tsv);

CREATE TABLE IF NOT EXISTS investigations (
    id uuid PRIMARY KEY,
    dag_id text NOT NULL,
    run_id text NOT NULL,
    status text NOT NULL,
    report jsonb,
    tokens int DEFAULT 0,
    latency_ms int DEFAULT 0,
    created_at timestamptz DEFAULT now()
);

CREATE TABLE reconciliation_runs (
    id          UUID PRIMARY KEY,
    started_at  TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL,
    mode        TEXT        NOT NULL CHECK (mode IN ('incremental','full')),
    checks      JSONB       NOT NULL DEFAULT '{}'
);
CREATE INDEX idx_reconciliation_runs_started ON reconciliation_runs(started_at);

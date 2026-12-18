CREATE TABLE risk_rules (
    code       TEXT PRIMARY KEY,
    params     JSONB       NOT NULL DEFAULT '{}',
    enabled    BOOLEAN     NOT NULL DEFAULT true,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE risk_decisions (
    id                UUID PRIMARY KEY,
    transfer_id       UUID        NOT NULL,
    sender_account_id UUID        NOT NULL,
    amount_minor      BIGINT      NOT NULL,
    currency          CHAR(3)     NOT NULL DEFAULT 'IDR',
    decision          TEXT        NOT NULL,
    reason_code       TEXT        NOT NULL DEFAULT '',
    rules_hit         TEXT[]      NOT NULL DEFAULT '{}',
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_risk_decisions_transfer UNIQUE (transfer_id),
    CONSTRAINT chk_risk_decisions_decision CHECK (decision IN ('APPROVED','REJECTED')),
    CONSTRAINT chk_risk_decisions_amount_positive CHECK (amount_minor > 0)
);
CREATE INDEX idx_risk_decisions_account_created ON risk_decisions(sender_account_id, created_at);

INSERT INTO risk_rules (code, params) VALUES
    ('MAX_PER_TX', '{"amount_minor": 10000000}'),
    ('DAILY_LIMIT', '{"amount_minor": 50000000}'),
    ('VELOCITY', '{"window_seconds": 60, "max_count": 10}')
ON CONFLICT (code) DO NOTHING;

CREATE TABLE outbox (
    id             UUID PRIMARY KEY,
    aggregate_type TEXT        NOT NULL,
    aggregate_id   UUID        NOT NULL,
    subject        TEXT        NOT NULL,
    payload        BYTEA       NOT NULL,
    headers        JSONB       NOT NULL DEFAULT '{}',
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at   TIMESTAMPTZ
);
CREATE INDEX idx_outbox_unpublished ON outbox(created_at, id) WHERE published_at IS NULL;
CREATE INDEX idx_outbox_aggregate ON outbox(aggregate_id, created_at, id) WHERE published_at IS NULL;

CREATE TABLE processed_events (
    consumer     TEXT        NOT NULL,
    event_id     UUID        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);

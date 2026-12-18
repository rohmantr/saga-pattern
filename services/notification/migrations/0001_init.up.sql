CREATE TABLE notifications (
    id                  UUID PRIMARY KEY,
    event_id            UUID        NOT NULL,
    event_type          TEXT        NOT NULL,
    transfer_id         UUID        NOT NULL,
    status              TEXT        NOT NULL DEFAULT 'PENDING',
    sender_account_id   UUID        NOT NULL,
    receiver_account_id UUID        NOT NULL,
    amount_minor        BIGINT      NOT NULL DEFAULT 0,
    currency            TEXT        NOT NULL DEFAULT '',
    reason              TEXT        NOT NULL DEFAULT '',
    attempts            BIGINT      NOT NULL DEFAULT 0,
    next_attempt_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error          TEXT        NOT NULL DEFAULT '',
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_notifications_event UNIQUE (event_id),
    CONSTRAINT chk_notifications_status CHECK (status IN ('PENDING','SENT','FAILED'))
);
CREATE INDEX idx_notifications_due ON notifications(next_attempt_at) WHERE status = 'PENDING';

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

CREATE TABLE processed_events (
    consumer     TEXT        NOT NULL,
    event_id     UUID        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);
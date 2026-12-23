CREATE TABLE idempotency_keys (
    user_id         UUID        NOT NULL,
    idem_key        TEXT        NOT NULL,
    request_hash    BYTEA       NOT NULL,
    response_status INT,
    response_body   JSONB,
    transfer_id     UUID        REFERENCES transfers(id),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at      TIMESTAMPTZ NOT NULL DEFAULT now() + interval '24 hours',
    PRIMARY KEY (user_id, idem_key),
    CONSTRAINT chk_idempotency_key_len CHECK (length(idem_key) BETWEEN 1 AND 255),
    CONSTRAINT chk_idempotency_request_hash CHECK (octet_length(request_hash) = 32)
);
CREATE INDEX idx_idempotency_expires ON idempotency_keys(expires_at);

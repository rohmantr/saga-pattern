CREATE TABLE transfers (
    id                  UUID PRIMARY KEY,
    user_id             UUID        NOT NULL,
    sender_account_id   UUID        NOT NULL,
    receiver_account_id UUID        NOT NULL,
    amount              BIGINT      NOT NULL,
    currency            CHAR(3)     NOT NULL DEFAULT 'IDR',
    fee_amount          BIGINT      NOT NULL DEFAULT 0,
    status              TEXT        NOT NULL DEFAULT 'PENDING',
    note                TEXT,
    trace_id            TEXT,
    deadline_at         TIMESTAMPTZ NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_transfers_amount_positive CHECK (amount > 0),
    CONSTRAINT chk_transfers_fee_non_negative CHECK (fee_amount >= 0),
    CONSTRAINT chk_transfers_status CHECK (status IN ('PENDING','RISK_APPROVED','FUNDS_HELD','COMPLETED','FAILED')),
    CONSTRAINT chk_transfer_distinct_accounts CHECK (sender_account_id <> receiver_account_id)
);
CREATE INDEX idx_transfers_user_created ON transfers(user_id, created_at DESC);
CREATE INDEX idx_transfers_user_id ON transfers(user_id, id DESC);
CREATE INDEX idx_transfers_deadline ON transfers(deadline_at)
    WHERE status IN ('PENDING','RISK_APPROVED','FUNDS_HELD');

CREATE TABLE transfer_status_history (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transfer_id UUID        NOT NULL REFERENCES transfers(id),
    from_status TEXT        CHECK (from_status IN ('PENDING','RISK_APPROVED','FUNDS_HELD','COMPLETED','FAILED')),
    to_status   TEXT        NOT NULL CHECK (to_status IN ('PENDING','RISK_APPROVED','FUNDS_HELD','COMPLETED','FAILED')),
    reason      TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_transfer_history_transfer ON transfer_status_history(transfer_id, id);
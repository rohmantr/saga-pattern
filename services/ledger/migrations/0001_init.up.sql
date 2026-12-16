CREATE TABLE accounts (
    id              UUID PRIMARY KEY,
    owner_id        UUID        NOT NULL,
    type            TEXT        NOT NULL CHECK (type IN ('USER','BANK_CLEARING','FEE_REVENUE','SUSPENSE')),
    currency        CHAR(3)     NOT NULL DEFAULT 'IDR',
    status          TEXT        NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE','FROZEN','CLOSED')),
    balance         BIGINT      NOT NULL DEFAULT 0,
    held_amount     BIGINT      NOT NULL DEFAULT 0,
    version         BIGINT      NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_user_non_negative
        CHECK (type <> 'USER' OR (balance >= 0 AND held_amount >= 0 AND held_amount <= balance))
);
CREATE INDEX idx_accounts_owner ON accounts(owner_id);

-- Satu dompet per pengguna per mata uang (TRD v2 8.1).
CREATE UNIQUE INDEX uq_user_wallet ON accounts(owner_id, currency) WHERE type = 'USER';

-- Satu akun sistem per tipe dan mata uang (TRD v2 8.1).
CREATE UNIQUE INDEX uq_system_account_type ON accounts(type, currency) WHERE type <> 'USER';

CREATE TABLE ledger_transactions (
    id              UUID PRIMARY KEY,
    transfer_id     UUID        NOT NULL,
    kind            TEXT        NOT NULL CHECK (kind IN ('TRANSFER','TOPUP','REVERSAL','FEE')),
    reverses_id     UUID        REFERENCES ledger_transactions(id),
    description     TEXT,
    trace_id        TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (transfer_id, kind)
);

CREATE TABLE ledger_entries (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id  UUID        NOT NULL REFERENCES ledger_transactions(id),
    account_id      UUID        NOT NULL REFERENCES accounts(id),
    direction       TEXT        NOT NULL CHECK (direction IN ('DEBIT','CREDIT')),
    entry_amount    BIGINT      NOT NULL CHECK (entry_amount > 0),
    entry_role      TEXT        NOT NULL DEFAULT 'PRINCIPAL'
                    CHECK (entry_role IN ('PRINCIPAL','FEE','TOPUP','REVERSAL')),
    balance_after   BIGINT      NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_entries_account_time ON ledger_entries(account_id, id DESC);
CREATE INDEX idx_entries_tx ON ledger_entries(transaction_id);

CREATE FUNCTION forbid_mutation() RETURNS trigger AS $$
BEGIN RAISE EXCEPTION 'ledger is append-only'; END; $$ LANGUAGE plpgsql;

CREATE TRIGGER trg_entries_immutable BEFORE UPDATE OR DELETE ON ledger_entries
    FOR EACH ROW EXECUTE FUNCTION forbid_mutation();
CREATE TRIGGER trg_tx_immutable BEFORE UPDATE OR DELETE ON ledger_transactions
    FOR EACH ROW EXECUTE FUNCTION forbid_mutation();

CREATE FUNCTION assert_balanced() RETURNS trigger AS $$
DECLARE diff BIGINT;
BEGIN
  SELECT COALESCE(SUM(CASE direction WHEN 'DEBIT' THEN entry_amount ELSE -entry_amount END),0)
    INTO diff FROM ledger_entries WHERE transaction_id = NEW.transaction_id;
  IF diff <> 0 THEN RAISE EXCEPTION 'unbalanced transaction %', NEW.transaction_id; END IF;
  RETURN NULL;
END; $$ LANGUAGE plpgsql;

CREATE CONSTRAINT TRIGGER trg_entries_balanced
    AFTER INSERT ON ledger_entries DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION assert_balanced();

CREATE TABLE holds (
    id              UUID PRIMARY KEY,
    transfer_id     UUID        NOT NULL UNIQUE,
    account_id      UUID        NOT NULL REFERENCES accounts(id),
    hold_amount     BIGINT      NOT NULL CHECK (hold_amount > 0),
    fee_amount      BIGINT      NOT NULL DEFAULT 0 CHECK (fee_amount >= 0),
    status          TEXT        NOT NULL CHECK (status IN ('HELD','CAPTURED','RELEASED')),
    expires_at      TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_hold_fee_lt_total CHECK (fee_amount < hold_amount)
);
CREATE INDEX idx_holds_expiry ON holds(expires_at) WHERE status = 'HELD';

INSERT INTO accounts (id, owner_id, type, currency) VALUES
    ('0193c000-0000-7000-8000-000000000001', '00000000-0000-0000-0000-000000000000', 'BANK_CLEARING', 'IDR'),
    ('0193c000-0000-7000-8000-000000000002', '00000000-0000-0000-0000-000000000000', 'FEE_REVENUE',   'IDR'),
    ('0193c000-0000-7000-8000-000000000003', '00000000-0000-0000-0000-000000000000', 'SUSPENSE',      'IDR')
ON CONFLICT DO NOTHING;

CREATE TABLE release_tombstones (
    transfer_id UUID PRIMARY KEY,
    reason      TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

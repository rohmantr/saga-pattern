DROP TABLE processed_events;
DROP TABLE outbox;
ALTER TABLE transfers
    DROP COLUMN failure_reason,
    DROP COLUMN version;

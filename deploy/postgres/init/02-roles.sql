-- Per-service Postgres roles with least privilege (ADR-023). Migrations run as
-- the owner; runtime services log in as *_svc and cannot DDL.
--
-- Passwords below are throwaway local values, mirrored in .env.example. They
-- are not secrets: production credentials are rotated out of band (M8+).

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ledger_svc') THEN
        CREATE ROLE ledger_svc LOGIN PASSWORD 'ledger_svc_local';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'transfer_svc') THEN
        CREATE ROLE transfer_svc LOGIN PASSWORD 'transfer_svc_local';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'risk_svc') THEN
        CREATE ROLE risk_svc LOGIN PASSWORD 'risk_svc_local';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'notification_svc') THEN
        CREATE ROLE notification_svc LOGIN PASSWORD 'notification_svc_local';
    END IF;
END $$;

\connect ledger

GRANT USAGE ON SCHEMA public TO ledger_svc;
-- Append-only tables: no UPDATE/DELETE, ever. Immutability does not rely on triggers.
GRANT SELECT, INSERT ON ledger_entries, ledger_transactions, release_tombstones, processed_events TO ledger_svc;
GRANT SELECT, INSERT, UPDATE ON accounts, holds, outbox TO ledger_svc;
GRANT SELECT, INSERT, DELETE ON reconciliation_runs TO ledger_svc;

\connect transfer

GRANT USAGE ON SCHEMA public TO transfer_svc;
GRANT SELECT, INSERT, UPDATE ON transfers, transfer_status_history, outbox TO transfer_svc;
GRANT INSERT ON processed_events TO transfer_svc;
-- Cleanup job deletes expired rows; the only DELETE this role holds.
GRANT SELECT, INSERT, UPDATE, DELETE ON idempotency_keys TO transfer_svc;

\connect risk

GRANT USAGE ON SCHEMA public TO risk_svc;
GRANT SELECT ON risk_rules TO risk_svc;
GRANT SELECT, INSERT ON risk_decisions TO risk_svc;
GRANT SELECT, INSERT, UPDATE ON outbox TO risk_svc;
GRANT INSERT ON processed_events TO risk_svc;

\connect notification

GRANT USAGE ON SCHEMA public TO notification_svc;
GRANT SELECT, INSERT, UPDATE ON notifications TO notification_svc;
GRANT SELECT, INSERT, UPDATE ON outbox TO notification_svc;
GRANT INSERT ON processed_events TO notification_svc;

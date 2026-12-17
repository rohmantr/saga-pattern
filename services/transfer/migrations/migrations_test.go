package migrations_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rohmantr/saga-pattern/pkg/testdb"
	"github.com/rohmantr/saga-pattern/services/transfer/migrations"
)

func TestMigrateUpDown(t *testing.T) {
	ctx := context.Background()
	pool, dsn := testdb.Schema(t)

	m, err := migrations.New(dsn)
	if err != nil {
		t.Fatalf("new migrate: %v", err)
	}
	t.Cleanup(func() { _, _ = m.Close() })

	if err := m.Up(); err != nil {
		t.Fatalf("up: %v", err)
	}
	for _, table := range []string{"transfers", "transfer_status_history", "idempotency_keys", "outbox", "processed_events"} {
		if !tableExists(t, pool, table) {
			t.Errorf("table %s missing after up", table)
		}
	}
	for _, c := range []struct {
		table string
		name  string
	}{
		{"transfers", "chk_transfers_amount_positive"},
		{"transfers", "chk_transfers_fee_non_negative"},
		{"transfers", "chk_transfers_status"},
		{"transfers", "chk_transfer_distinct_accounts"},
		{"idempotency_keys", "chk_idempotency_key_len"},
		{"idempotency_keys", "chk_idempotency_request_hash"},
	} {
		if !constraintExists(t, pool, c.table, c.name) {
			t.Errorf("CHECK %s.%s missing", c.table, c.name)
		}
	}
	var feeDefault string
	if err := pool.QueryRow(ctx,
		`SELECT COALESCE(column_default, '') FROM information_schema.columns
		 WHERE table_name = 'transfers' AND column_name = 'fee_amount'`).Scan(&feeDefault); err != nil {
		t.Fatalf("fee_amount default: %v", err)
	}
	if feeDefault == "" {
		t.Error("fee_amount has no default")
	}
	if !indexExists(t, pool, "idx_transfers_user_created") {
		t.Error("per-user list index missing")
	}
	if !indexExists(t, pool, "idx_transfers_deadline") {
		t.Error("partial deadline index missing")
	}
	if !indexExists(t, pool, "idx_transfers_user_id") {
		t.Error("UUID keyset list index missing")
	}
	if !indexExists(t, pool, "idx_idempotency_expires") {
		t.Error("idempotency cleanup index missing")
	}
	if !indexExists(t, pool, "idx_outbox_unpublished") {
		t.Error("outbox unpublished index missing")
	}
	if !indexExists(t, pool, "idx_outbox_aggregate") {
		t.Error("outbox aggregate index missing")
	}

	if err := insertFixture(t, pool); err != nil {
		t.Fatalf("fixture: %v", err)
	}
	var expiresDelta time.Duration
	if err := pool.QueryRow(ctx, `
		INSERT INTO idempotency_keys (user_id, idem_key, request_hash)
		VALUES ('00000000-0000-0000-0000-000000000001', 'fixture-key', decode(repeat('ab', 32), 'hex'))
		RETURNING expires_at - created_at`).Scan(&expiresDelta); err != nil {
		t.Fatalf("idempotency fixture: %v", err)
	}
	if expiresDelta != 24*time.Hour {
		t.Errorf("default idempotency TTL = %s, want 24h", expiresDelta)
	}
	var fromNull, toStatus string
	if err := pool.QueryRow(ctx,
		`SELECT COALESCE(from_status, '<null>'), to_status FROM transfer_status_history`).Scan(&fromNull, &toStatus); err != nil {
		t.Fatalf("history row: %v", err)
	}
	if fromNull != "<null>" || toStatus != "PENDING" {
		t.Errorf("history = %s -> %s, want <null> -> PENDING", fromNull, toStatus)
	}

	if err := m.Down(); err != nil {
		t.Fatalf("down: %v", err)
	}
	for _, table := range []string{"transfers", "transfer_status_history", "idempotency_keys", "outbox", "processed_events"} {
		if tableExists(t, pool, table) {
			t.Errorf("table %s still present after down", table)
		}
	}
}

// insertFixture writes a transfer directly, bypassing the API on purpose: the
// migration, not the service, must guarantee the CHECK constraints.
func insertFixture(t *testing.T, pool *pgxpool.Pool) error {
	t.Helper()
	ctx := context.Background()
	_, err := pool.Exec(ctx, `
		INSERT INTO transfers (id, user_id, sender_account_id, receiver_account_id, amount, currency, status, deadline_at)
		VALUES ('01930000-0000-7000-8000-000000000001', '01930000-0000-7000-8000-000000000002',
		        '01930000-0000-7000-8000-000000000003', '01930000-0000-7000-8000-000000000004',
		        15000, 'IDR', 'PENDING', now() + interval '60 seconds')`)
	if err != nil {
		return err
	}
	_, err = pool.Exec(ctx,
		`INSERT INTO transfer_status_history (transfer_id, to_status) VALUES ('01930000-0000-7000-8000-000000000001', 'PENDING')`)
	return err
}

func tableExists(t *testing.T, pool *pgxpool.Pool, table string) bool {
	t.Helper()
	var exists bool
	if err := pool.QueryRow(context.Background(), "SELECT to_regclass($1) IS NOT NULL", table).Scan(&exists); err != nil {
		t.Fatalf("to_regclass(%s): %v", table, err)
	}
	return exists
}

func constraintExists(t *testing.T, pool *pgxpool.Pool, table, constraint string) bool {
	t.Helper()
	var exists bool
	err := pool.QueryRow(context.Background(),
		`SELECT EXISTS (
			SELECT 1 FROM pg_constraint c
			JOIN pg_class t ON t.oid = c.conrelid
			WHERE t.relname = $1 AND c.conname = $2)`, table, constraint).Scan(&exists)
	if err != nil {
		t.Fatalf("constraint %s: %v", constraint, err)
	}
	return exists
}

func indexExists(t *testing.T, pool *pgxpool.Pool, index string) bool {
	t.Helper()
	var exists bool
	if err := pool.QueryRow(context.Background(), "SELECT to_regclass($1) IS NOT NULL", index).Scan(&exists); err != nil {
		t.Fatalf("to_regclass(%s): %v", index, err)
	}
	return exists
}

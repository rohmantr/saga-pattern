package migrations_test

import (
	"context"
	"errors"
	"testing"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rohmantr/saga-pattern/pkg/testdb"
	"github.com/rohmantr/saga-pattern/services/ledger/migrations"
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
	for _, table := range []string{"accounts", "ledger_transactions", "ledger_entries", "holds", "outbox", "processed_events", "reconciliation_runs"} {
		if !tableExists(t, pool, table) {
			t.Errorf("table %s missing after up", table)
		}
	}

	var seeded int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM accounts WHERE type <> 'USER'").Scan(&seeded); err != nil {
		t.Fatalf("count seeded: %v", err)
	}
	if seeded != 3 {
		t.Errorf("seeded system accounts = %d, want 3", seeded)
	}

	// Re-running up is a no-op and must not duplicate the seed.
	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		t.Fatalf("second up: %v", err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM accounts").Scan(&seeded); err != nil {
		t.Fatalf("count after second up: %v", err)
	}
	if seeded != 3 {
		t.Errorf("accounts after second up = %d, want 3", seeded)
	}

	if err := m.Down(); err != nil {
		t.Fatalf("down: %v", err)
	}
	for _, table := range []string{"accounts", "ledger_transactions", "ledger_entries", "holds", "outbox", "processed_events", "reconciliation_runs"} {
		if tableExists(t, pool, table) {
			t.Errorf("table %s still present after down", table)
		}
	}
}

func tableExists(t *testing.T, pool *pgxpool.Pool, table string) bool {
	t.Helper()
	var exists bool
	if err := pool.QueryRow(context.Background(), "SELECT to_regclass($1) IS NOT NULL", table).Scan(&exists); err != nil {
		t.Fatalf("to_regclass(%s): %v", table, err)
	}
	return exists
}

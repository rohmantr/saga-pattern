package migrations_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rohmantr/saga-pattern/pkg/testdb"
	"github.com/rohmantr/saga-pattern/services/risk/migrations"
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
	for _, table := range []string{"risk_rules", "risk_decisions", "outbox", "processed_events"} {
		if !tableExists(t, pool, table) {
			t.Errorf("table %s missing after up", table)
		}
	}
	if !indexExists(t, pool, "idx_risk_decisions_account_created") {
		t.Error("(sender_account_id, created_at) index missing")
	}
	if !indexExists(t, pool, "uq_risk_decisions_transfer") {
		t.Error("unique transfer_id constraint missing")
	}

	var seeded int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM risk_rules WHERE code IN ('MAX_PER_TX','DAILY_LIMIT','VELOCITY')").Scan(&seeded); err != nil {
		t.Fatalf("count rules: %v", err)
	}
	if seeded != 3 {
		t.Errorf("seeded risk rules = %d, want 3", seeded)
	}

	if err := m.Down(); err != nil {
		t.Fatalf("down: %v", err)
	}
	for _, table := range []string{"risk_rules", "risk_decisions", "outbox", "processed_events"} {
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

func indexExists(t *testing.T, pool *pgxpool.Pool, index string) bool {
	t.Helper()
	var exists bool
	if err := pool.QueryRow(context.Background(), "SELECT to_regclass($1) IS NOT NULL", index).Scan(&exists); err != nil {
		t.Fatalf("to_regclass(%s): %v", index, err)
	}
	return exists
}

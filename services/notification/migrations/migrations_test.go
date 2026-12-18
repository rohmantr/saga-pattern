package migrations_test

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rohmantr/saga-pattern/pkg/testdb"
	"github.com/rohmantr/saga-pattern/services/notification/migrations"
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
	for _, table := range []string{"notifications", "outbox", "processed_events"} {
		if !tableExists(t, pool, table) {
			t.Errorf("table %s missing after up", table)
		}
	}
	if !indexExists(t, pool, "uq_notifications_event") {
		t.Error("unique event_id constraint missing")
	}
	if !indexExists(t, pool, "idx_notifications_due") {
		t.Error("due scan index missing")
	}

	var statusDomain string
	if err := pool.QueryRow(ctx, `
		SELECT coalesce(string_agg(pg_get_constraintdef(oid), ' '), '')
		FROM pg_constraint
		WHERE conrelid = 'notifications'::regclass AND contype = 'c'`).Scan(&statusDomain); err != nil {
		t.Fatalf("status check: %v", err)
	}
	for _, want := range []string{"PENDING", "SENT", "FAILED"} {
		if !strings.Contains(statusDomain, want) {
			t.Errorf("status check %q does not admit %s", statusDomain, want)
		}
	}

	if err := m.Down(); err != nil {
		t.Fatalf("down: %v", err)
	}
	for _, table := range []string{"notifications", "outbox", "processed_events"} {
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

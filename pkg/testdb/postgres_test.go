package testdb_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rohmantr/saga-pattern/pkg/testdb"
)

func TestPoolAppliesMigration(t *testing.T) {
	pool := testdb.Pool(t, createTable(t, "pool_migrated"))
	if !tableExists(t, pool, "pool_migrated") {
		t.Error("table pool_migrated missing after Pool")
	}
}

func TestSchemaIsEmpty(t *testing.T) {
	pool, _ := testdb.Schema(t)
	if tableExists(t, pool, "pool_migrated") {
		t.Error("table pool_migrated present without migration")
	}
}

func createTable(t *testing.T, name string) func(string) error {
	t.Helper()
	return func(dsn string) error {
		ctx := context.Background()
		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close(ctx) }()
		_, err = conn.Exec(ctx, "CREATE TABLE "+name+" (id int)")
		return err
	}
}

func tableExists(t *testing.T, pool *pgxpool.Pool, name string) bool {
	t.Helper()
	var exists bool
	if err := pool.QueryRow(context.Background(), "SELECT to_regclass($1) IS NOT NULL", name).Scan(&exists); err != nil {
		t.Fatalf("to_regclass(%s): %v", name, err)
	}
	return exists
}

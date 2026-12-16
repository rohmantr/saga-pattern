package testdb

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

var (
	once    sync.Once
	baseURL string
	baseErr error
	seq     atomic.Uint64
)

// Pool returns a migrated schema pool; every test gets its own schema.
// migrate applies the caller's service migrations to the new schema.
func Pool(t testing.TB, migrate func(databaseURL string) error) *pgxpool.Pool {
	t.Helper()
	pool, dsn := Schema(t)
	if err := migrate(dsn); err != nil {
		t.Fatalf("testdb: migrate: %v", err)
	}
	return pool
}

// Schema returns an empty, freshly created schema (no migrations applied).
func Schema(t testing.TB) (*pgxpool.Pool, string) {
	t.Helper()
	base := container(t)
	ctx := context.Background()

	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatalf("testdb: admin connect: %v", err)
	}
	schema := schemaName(t.Name(), seq.Add(1))
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("testdb: create schema: %v", err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		_ = admin.Close(ctx)
	})

	dsn := withSearchPath(base, schema)
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("testdb: pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool, dsn
}

func container(t testing.TB) string {
	t.Helper()
	once.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		c, err := tcpostgres.Run(ctx, "postgres:19-alpine",
			tcpostgres.WithDatabase("testdb"),
			tcpostgres.WithUsername("testdb"),
			tcpostgres.WithPassword("testdb"),
			testcontainers.WithWaitStrategy(
				wait.ForLog("database system is ready to accept connections").
					WithOccurrence(2).
					WithStartupTimeout(60*time.Second),
			),
		)
		if err != nil {
			baseErr = err
			return
		}
		baseURL, baseErr = c.ConnectionString(ctx, "sslmode=disable")
	})
	if baseErr != nil {
		t.Fatalf("testdb: start postgres: %v", baseErr)
	}
	return baseURL
}

func schemaName(testName string, n uint64) string {
	var b strings.Builder
	for _, r := range strings.ToLower(testName) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	name := b.String()
	if len(name) > 40 {
		name = name[:40]
	}
	return fmt.Sprintf("s_%s_%d", name, n)
}

func withSearchPath(dsn, schema string) string {
	u, err := url.Parse(dsn)
	if err != nil {
		return dsn
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return u.String()
}

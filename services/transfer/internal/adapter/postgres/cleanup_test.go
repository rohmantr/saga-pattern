package postgres_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rohmantr/saga-pattern/pkg/testdb"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/adapter/postgres"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/app"
	"github.com/rohmantr/saga-pattern/services/transfer/migrations"
)

func seedIdempotencyKeys(t *testing.T, pool *pgxpool.Pool, user uuid.UUID, prefix string, expiresAt time.Time, n int) {
	t.Helper()
	_, err := pool.Exec(t.Context(), `
		INSERT INTO idempotency_keys (user_id, idem_key, request_hash, expires_at)
		SELECT $1, $2 || g, decode(repeat('ab', 32), 'hex'), $3
		FROM generate_series(1, $4) g`, user, prefix, expiresAt, n)
	if err != nil {
		t.Fatalf("seed %s keys: %v", prefix, err)
	}
}

func countIdempotencyKeys(t *testing.T, pool *pgxpool.Pool, prefix string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(t.Context(),
		`SELECT count(*) FROM idempotency_keys WHERE idem_key LIKE $1`, prefix+"%").Scan(&n); err != nil {
		t.Fatalf("count %s keys: %v", prefix, err)
	}
	return n
}

func TestCleanupDeletesExpiredKeysInBatches(t *testing.T) {
	pool := testdb.Pool(t, migrations.Up)
	user := uuid.Must(uuid.NewV7())
	// More than one batch: the drain must loop until a partial batch.
	seedIdempotencyKeys(t, pool, user, "expired-", time.Now().Add(-time.Hour), 1001)
	seedIdempotencyKeys(t, pool, user, "active-", time.Now().Add(time.Hour), 2)

	deleted, err := app.NewCleanup(postgres.New(pool)).Drain(t.Context())
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	if deleted != 1001 {
		t.Errorf("deleted = %d, want 1001", deleted)
	}
	if n := countIdempotencyKeys(t, pool, "expired-"); n != 0 {
		t.Errorf("expired keys left = %d, want 0", n)
	}
	if n := countIdempotencyKeys(t, pool, "active-"); n != 2 {
		t.Errorf("active keys = %d, want 2 (untouched)", n)
	}
}

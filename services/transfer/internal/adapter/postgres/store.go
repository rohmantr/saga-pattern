package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rohmantr/saga-pattern/services/transfer/internal/adapter/postgres/sqlc"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/app"
)

type Store struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// RunTx retries the whole transaction on serialization failure and deadlock.
func (s *Store) RunTx(ctx context.Context, fn func(app.Tx) error) error {
	var err error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		err = s.runTx(ctx, fn)
		if err == nil || !retryable(err) || attempt == maxAttempts {
			return err
		}
		if waitErr := sleepBackoff(ctx, attempt); waitErr != nil {
			return waitErr
		}
	}
	return err
}

func (s *Store) runTx(ctx context.Context, fn func(app.Tx) error) error {
	pgxTx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = pgxTx.Rollback(context.WithoutCancel(ctx)) }()

	if err := fn(&tx{q: newQueries(pgxTx)}); err != nil {
		return err
	}
	return pgxTx.Commit(ctx)
}

func retryable(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	return pgErr.Code == "40001" || pgErr.Code == "40P01"
}

func noRows(err error) bool { return errors.Is(err, pgx.ErrNoRows) }

func (s *Store) DeleteExpiredIdempotencyKeys(ctx context.Context, limit int32) (int64, error) {
	return sqlc.New(s.pool).DeleteExpiredIdempotencyKeys(ctx, limit)
}

var _ app.Store = (*Store)(nil)
var _ app.CleanupStore = (*Store)(nil)
var _ app.Tx = (*tx)(nil)

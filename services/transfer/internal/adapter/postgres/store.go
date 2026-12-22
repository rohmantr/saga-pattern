package postgres

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rohmantr/saga-pattern/pkg/idempotency"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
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

func (s *Store) RunIdempotentTx(ctx context.Context, fn func(app.Tx) error) error {
	return s.RunTx(ctx, fn)
}

// PendingOutbox counts rows still unpublished for the outbox_pending gauge.
func (s *Store) PendingOutbox(ctx context.Context) (int, error) {
	var n int
	err := s.pool.QueryRow(ctx, "SELECT count(*) FROM outbox WHERE published_at IS NULL").Scan(&n)
	return n, err
}

func (s *Store) RunRelayTx(ctx context.Context, fn func(outbox.RelayTx) error) error {
	var err error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		err = s.runRelayTx(ctx, fn)
		if err == nil || !retryable(err) || attempt == maxAttempts {
			return err
		}
		if waitErr := sleepBackoff(ctx, attempt); waitErr != nil {
			return waitErr
		}
	}
	return err
}

func (s *Store) runRelayTx(ctx context.Context, fn func(outbox.RelayTx) error) error {
	pgxTx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = pgxTx.Rollback(context.WithoutCancel(ctx)) }()

	if err := fn(&relayTx{q: newQueries(pgxTx)}); err != nil {
		return err
	}
	return pgxTx.Commit(ctx)
}

type relayTx struct {
	q *sqlc.Queries
}

func (r *relayTx) ClaimUnpublished(ctx context.Context, limit int) ([]outbox.Event, error) {
	rows, err := r.q.ClaimUnpublishedOutbox(ctx, int64(limit))
	if err != nil {
		return nil, err
	}
	events := make([]outbox.Event, 0, len(rows))
	for _, row := range rows {
		ev, err := toOutboxEvent(row)
		if err != nil {
			return nil, err
		}
		events = append(events, ev)
	}
	return events, nil
}

func (r *relayTx) MarkPublished(ctx context.Context, id uuid.UUID) error {
	return r.q.MarkOutboxPublished(ctx, id)
}

func (s *Store) DeleteExpiredIdempotencyKeys(ctx context.Context, limit int32) (int64, error) {
	return sqlc.New(s.pool).DeleteExpiredIdempotencyKeys(ctx, limit)
}

var _ app.Store = (*Store)(nil)
var _ app.CleanupStore = (*Store)(nil)
var _ app.Tx = (*tx)(nil)
var _ outbox.Store = (*Store)(nil)
var _ idempotency.Store[app.Tx] = (*Store)(nil)

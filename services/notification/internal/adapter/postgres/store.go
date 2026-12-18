package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rohmantr/saga-pattern/services/notification/internal/adapter/postgres/sqlc"
	"github.com/rohmantr/saga-pattern/services/notification/internal/app"
	"github.com/rohmantr/saga-pattern/services/notification/internal/domain"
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

func (s *Store) RunIdempotentTx(ctx context.Context, fn func(app.Tx) error) error {
	return s.RunTx(ctx, fn)
}

func (s *Store) ListDue(ctx context.Context, now time.Time, limit int) ([]domain.Notification, error) {
	rows, err := sqlc.New(s.pool).ListDueNotifications(ctx, sqlc.ListDueNotificationsParams{
		NextAttemptAt: now,
		Column1:       int64(limit),
	})
	if err != nil {
		return nil, err
	}
	out := make([]domain.Notification, 0, len(rows))
	for _, row := range rows {
		out = append(out, toNotification(row))
	}
	return out, nil
}

func (s *Store) MarkSent(ctx context.Context, id uuid.UUID, attempts int) error {
	return sqlc.New(s.pool).MarkNotificationSent(ctx, sqlc.MarkNotificationSentParams{
		ID:       id,
		Attempts: int64(attempts),
	})
}

func (s *Store) MarkFailed(ctx context.Context, id uuid.UUID, attempts int, lastError string) error {
	return sqlc.New(s.pool).MarkNotificationFailed(ctx, sqlc.MarkNotificationFailedParams{
		ID:        id,
		Attempts:  int64(attempts),
		LastError: lastError,
	})
}

func (s *Store) RecordAttempt(ctx context.Context, id uuid.UUID, attempts int, lastError string, nextAttemptAt time.Time) error {
	return sqlc.New(s.pool).RecordNotificationAttempt(ctx, sqlc.RecordNotificationAttemptParams{
		ID:            id,
		Attempts:      int64(attempts),
		LastError:     lastError,
		NextAttemptAt: nextAttemptAt,
	})
}

func (s *Store) DeferAttempt(ctx context.Context, id uuid.UUID, nextAttemptAt time.Time) error {
	return sqlc.New(s.pool).DeferNotificationAttempt(ctx, sqlc.DeferNotificationAttemptParams{
		ID:            id,
		NextAttemptAt: nextAttemptAt,
	})
}

var _ app.Store = (*Store)(nil)
var _ app.Tx = (*tx)(nil)

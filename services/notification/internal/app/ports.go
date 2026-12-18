package app

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/idempotency"
	"github.com/rohmantr/saga-pattern/services/notification/internal/domain"
)

// Tx is the unit of work the consumer runs in; the postgres adapter owns the
// transaction and its deadlock retry.
type Tx interface {
	idempotency.Tx
	InsertNotification(ctx context.Context, n domain.Notification) (bool, error)
}

// DeliveryStore mutates the notifications locked by WithDue; it is the same
// store, bound to the batch transaction.
type DeliveryStore interface {
	MarkSent(ctx context.Context, id uuid.UUID, attempts int) error
	MarkFailed(ctx context.Context, id uuid.UUID, attempts int, lastError string) error
	RecordAttempt(ctx context.Context, id uuid.UUID, attempts int, lastError string, nextAttemptAt time.Time) error
	DeferAttempt(ctx context.Context, id uuid.UUID, nextAttemptAt time.Time) error
}

type Store interface {
	idempotency.Store[Tx]
	// WithDue locks the due notifications with FOR UPDATE SKIP LOCKED for the
	// whole callback, so concurrent workers cannot pick the same rows.
	WithDue(ctx context.Context, now time.Time, limit int, fn func(DeliveryStore, []domain.Notification) error) error
	MarkSent(ctx context.Context, id uuid.UUID, attempts int) error
	MarkFailed(ctx context.Context, id uuid.UUID, attempts int, lastError string) error
	RecordAttempt(ctx context.Context, id uuid.UUID, attempts int, lastError string, nextAttemptAt time.Time) error
	DeferAttempt(ctx context.Context, id uuid.UUID, nextAttemptAt time.Time) error
}

// Sender posts one notification to the webhook target; a nil error means the
// target accepted it (2xx) or there is no target configured.
type Sender interface {
	Send(ctx context.Context, n domain.Notification) error
}

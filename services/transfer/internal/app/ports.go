package app

import (
	"context"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/idempotency"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/domain"
)

// Tx is the unit of work the use cases run in; the postgres adapter owns the
// transaction and its deadlock retry.
type Tx interface {
	idempotency.Tx
	InsertTransfer(ctx context.Context, t domain.Transfer) (domain.Transfer, error)
	InsertStatusChange(ctx context.Context, c domain.StatusChange) error
	InsertIdempotencyKey(ctx context.Context, r domain.IdempotencyRecord) (bool, error)
	IdempotencyRecord(ctx context.Context, userID uuid.UUID, key string) (domain.IdempotencyRecord, error)
	CompleteIdempotencyKey(ctx context.Context, r domain.IdempotencyRecord) error
	LockTransfer(ctx context.Context, id uuid.UUID) (domain.Transfer, error)
	LockDueTransfers(ctx context.Context, limit int) ([]domain.Transfer, error)
	UpdateTransferStatus(ctx context.Context, id uuid.UUID, expectedVersion int64, expectedStatus, nextStatus domain.Status, failureReason *string) (bool, error)
}

type Store interface {
	idempotency.Store[Tx]
	outbox.Store
	RunTx(ctx context.Context, fn func(Tx) error) error
	Transfer(ctx context.Context, id uuid.UUID) (domain.Transfer, error)
	History(ctx context.Context, transferID uuid.UUID) ([]domain.StatusChange, error)
	List(ctx context.Context, userID uuid.UUID, q ListQuery) ([]domain.Transfer, error)
}

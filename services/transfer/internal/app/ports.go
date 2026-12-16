package app

import (
	"context"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/services/transfer/internal/domain"
)

// Tx is the unit of work the use cases run in; the postgres adapter owns the
// transaction and its deadlock retry.
type Tx interface {
	InsertTransfer(ctx context.Context, t domain.Transfer) (domain.Transfer, error)
	InsertStatusChange(ctx context.Context, c domain.StatusChange) error
	InsertIdempotencyKey(ctx context.Context, r domain.IdempotencyRecord) (bool, error)
	IdempotencyRecord(ctx context.Context, userID uuid.UUID, key string) (domain.IdempotencyRecord, error)
	CompleteIdempotencyKey(ctx context.Context, r domain.IdempotencyRecord) error
}

type Store interface {
	RunTx(ctx context.Context, fn func(Tx) error) error
	Transfer(ctx context.Context, id uuid.UUID) (domain.Transfer, error)
	History(ctx context.Context, transferID uuid.UUID) ([]domain.StatusChange, error)
	List(ctx context.Context, userID uuid.UUID, q ListQuery) ([]domain.Transfer, error)
}

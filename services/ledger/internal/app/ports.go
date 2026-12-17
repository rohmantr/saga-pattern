package app

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/idempotency"
	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/domain"
)

// Tx is the unit of work the use cases run in; the postgres adapter owns the
// transaction and its deadlock retry.
type Tx interface {
	idempotency.Tx
	InsertAccount(ctx context.Context, a domain.Account) (bool, error)
	AccountByOwner(ctx context.Context, ownerID uuid.UUID, currency domain.Currency) (domain.Account, error)

	LockAccounts(ctx context.Context, ids []uuid.UUID) ([]domain.Account, error)
	InsertTransaction(ctx context.Context, t domain.Transaction) (domain.Transaction, error)
	InsertEntry(ctx context.Context, e domain.Entry) error
	ApplyBalance(ctx context.Context, accountID uuid.UUID, balanceDelta, heldDelta money.Amount) error
	TransactionByTransfer(ctx context.Context, transferID uuid.UUID, kind domain.TxKind) (domain.Transaction, error)

	InsertHold(ctx context.Context, h domain.Hold) (domain.Hold, error)
	LockHold(ctx context.Context, transferID uuid.UUID) (domain.Hold, error)
	SetHoldStatus(ctx context.Context, holdID uuid.UUID, status domain.HoldStatus) error
	LockExpiredHolds(ctx context.Context, limit int) ([]domain.Hold, error)

	// LockTransfer takes the per-transfer advisory lock before any row lock.
	LockTransfer(ctx context.Context, transferID uuid.UUID) error
	InsertTombstone(ctx context.Context, transferID uuid.UUID, reason string) error
	TombstoneExists(ctx context.Context, transferID uuid.UUID) (bool, error)
}

type Store interface {
	idempotency.Store[Tx]
	outbox.Store
	RunTx(ctx context.Context, fn func(Tx) error) error
	Account(ctx context.Context, id uuid.UUID) (domain.Account, error)
	Entries(ctx context.Context, accountID uuid.UUID, q EntriesQuery) ([]domain.Entry, error)
}

// HoldInput is one transfer's hold: sender wallet, receiver wallet, principal and fee.
type HoldInput struct {
	TransferID uuid.UUID
	SenderID   uuid.UUID
	ReceiverID uuid.UUID
	OwnerID    uuid.UUID
	Amount     money.Amount
	Fee        money.Amount
	// ExpiresAt comes from the hold event; zero falls back to the service TTL.
	ExpiresAt time.Time
}

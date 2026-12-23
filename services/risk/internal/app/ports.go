package app

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/idempotency"
	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/services/risk/internal/domain"
)

// Tx is the unit of work the risk consumer runs in; the postgres adapter owns
// the transaction and its deadlock retry.
type Tx interface {
	idempotency.Tx
	LockSenderAccount(ctx context.Context, senderID uuid.UUID) error
	ApprovedToday(ctx context.Context, senderID uuid.UUID) (money.Amount, error)
	DecisionsSince(ctx context.Context, senderID uuid.UUID, since time.Time) (int64, error)
	InsertDecision(ctx context.Context, d domain.RiskDecision) (bool, error)
	ListRules(ctx context.Context) ([]domain.RiskRule, error)
}

type Store interface {
	idempotency.Store[Tx]
	outbox.Store
	ListRules(ctx context.Context) ([]domain.RiskRule, error)
}

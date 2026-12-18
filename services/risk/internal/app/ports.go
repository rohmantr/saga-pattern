package app

import (
	"context"

	"github.com/rohmantr/saga-pattern/pkg/idempotency"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/services/risk/internal/domain"
)

// Tx is the unit of work the risk consumer runs in; the postgres adapter owns
// the transaction and its deadlock retry.
type Tx interface {
	idempotency.Tx
	InsertDecision(ctx context.Context, d domain.RiskDecision) (bool, error)
	ListRules(ctx context.Context) ([]domain.RiskRule, error)
}

type Store interface {
	idempotency.Store[Tx]
	outbox.Store
	ListRules(ctx context.Context) ([]domain.RiskRule, error)
}

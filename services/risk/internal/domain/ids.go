package domain

import (
	"time"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/money"
)

// Currency is an ISO 4217 code.
type Currency string

const CurrencyIDR Currency = "IDR"

// Decision is the risk outcome persisted for one transfer.
type Decision string

const (
	DecisionApproved Decision = "APPROVED"
	DecisionRejected Decision = "REJECTED"
)

// RiskRule is one configurable check stored in risk_rules.
type RiskRule struct {
	Code    string
	Params  []byte
	Enabled bool
}

// RiskDecision is the auditable outcome of evaluating one transfer.
type RiskDecision struct {
	ID              uuid.UUID
	TransferID      uuid.UUID
	SenderAccountID uuid.UUID
	Amount          money.Amount
	Currency        Currency
	Decision        Decision
	ReasonCode      string
	RulesHit        []string
	CreatedAt       time.Time
}

func NewID() (uuid.UUID, error) { return uuid.NewV7() }

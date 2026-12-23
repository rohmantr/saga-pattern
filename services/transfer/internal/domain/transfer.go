package domain

import (
	"time"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/money"
)

type Status string

const (
	StatusPending      Status = "PENDING"
	StatusRiskApproved Status = "RISK_APPROVED"
	StatusFundsHeld    Status = "FUNDS_HELD"
	StatusCompleted    Status = "COMPLETED"
	StatusFailed       Status = "FAILED"
)

type Currency string

const CurrencyIDR Currency = "IDR"

type Transfer struct {
	ID                uuid.UUID
	UserID            uuid.UUID
	SenderAccountID   uuid.UUID
	ReceiverAccountID uuid.UUID
	Amount            money.Amount
	Currency          Currency
	FeeAmount         money.Amount
	Status            Status
	FailureReason     *string
	Version           int64
	Note              *string
	TraceID           string
	DeadlineAt        time.Time
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

// StatusChange is one entry of a transfer's status history; FromStatus is nil
// for the initial transition into PENDING.
type StatusChange struct {
	ID         int64
	TransferID uuid.UUID
	FromStatus *Status
	ToStatus   Status
	Reason     *string
	CreatedAt  time.Time
}

type CreateInput struct {
	UserID            uuid.UUID
	SenderAccountID   uuid.UUID
	ReceiverAccountID uuid.UUID
	Amount            money.Amount
	Currency          Currency
	Note              *string
	TraceID           string
	IdempotencyKey    string
}

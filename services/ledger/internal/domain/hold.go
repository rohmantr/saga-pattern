package domain

import (
	"time"

	"github.com/google/uuid"
	"github.com/rohmantr/saga-pattern/pkg/money"
)

type HoldStatus string

const (
	HoldStatusHeld     HoldStatus = "HELD"
	HoldStatusCaptured HoldStatus = "CAPTURED"
	HoldStatusReleased HoldStatus = "RELEASED"
)

type Hold struct {
	ID         uuid.UUID
	TransferID uuid.UUID
	AccountID  uuid.UUID
	Amount     money.Amount
	FeeAmount  money.Amount
	Status     HoldStatus
	ExpiresAt  time.Time
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// Total is what the sender has withheld: principal plus fee.
func (h Hold) Total() money.Amount {
	if h.FeeAmount <= 0 {
		return h.Amount
	}
	return h.Amount + h.FeeAmount
}

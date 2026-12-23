package domain

import (
	"time"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/money"
)

// Status is the delivery state of one notification.
type Status string

const (
	StatusPending Status = "PENDING"
	StatusSent    Status = "SENT"
	StatusFailed  Status = "FAILED"
)

// Outcome is the transfer outcome carried in the delivered body.
const (
	OutcomeCompleted = "COMPLETED"
	OutcomeFailed    = "FAILED"
)

const (
	EventTransferCompleted = "transfer.completed"
	EventTransferFailed    = "transfer.failed"
)

// Notification is one stored transfer outcome, pending or done delivery.
type Notification struct {
	ID                uuid.UUID
	EventID           uuid.UUID
	EventType         string
	TransferID        uuid.UUID
	Status            Status
	SenderAccountID   uuid.UUID
	ReceiverAccountID uuid.UUID
	Amount            money.Amount
	Currency          string
	Reason            string
	Attempts          int
	NextAttemptAt     time.Time
	LastError         string
	CreatedAt         time.Time
}

// Outcome is the transfer status the target sees for this event type.
func (n Notification) Outcome() string {
	if n.EventType == EventTransferFailed {
		return OutcomeFailed
	}
	return OutcomeCompleted
}

func NewID() (uuid.UUID, error) { return uuid.NewV7() }

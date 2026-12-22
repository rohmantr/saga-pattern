package outbox

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
)

// Event is one outbox row: the business aggregate plus the serialized envelope.
type Event struct {
	ID            uuid.UUID
	AggregateType string
	AggregateID   uuid.UUID
	Subject       string
	Payload       []byte
	Headers       map[string]string
	CreatedAt     time.Time
}

// Tx is a database transaction that can write an outbox row.
type Tx interface {
	InsertOutbox(ctx context.Context, e Event) error
}

// RelayTx is the transaction scope used by the polling relay so FOR UPDATE
// SKIP LOCKED holds row locks until published rows are marked.
type RelayTx interface {
	ClaimUnpublished(ctx context.Context, limit int) ([]Event, error)
	MarkPublished(ctx context.Context, id uuid.UUID) error
}

// Store is the database interface for outbox relay operations.
type Store interface {
	RunRelayTx(ctx context.Context, fn func(tx RelayTx) error) error
}

// PendingStore optionally reports unpublished rows so the relay can publish
// the outbox_pending gauge. Stores without it simply skip the gauge.
type PendingStore interface {
	PendingOutbox(ctx context.Context) (int, error)
}

// Writer writes event rows in the caller's transaction (ADR-003).
type Writer struct{}

// Write inserts one event row. The caller owns the transaction.
func (Writer) Write(ctx context.Context, tx Tx, e Event) error {
	if e.ID == uuid.Nil {
		id, err := uuid.NewV7()
		if err != nil {
			return err
		}
		e.ID = id
	}
	if e.AggregateID == uuid.Nil {
		return errors.New("outbox: aggregate id is required")
	}
	if e.Subject == "" {
		return errors.New("outbox: subject is required")
	}
	if e.AggregateType == "" {
		return errors.New("outbox: aggregate type is required")
	}
	if e.CreatedAt.IsZero() {
		e.CreatedAt = time.Now().UTC()
	}
	return tx.InsertOutbox(ctx, e)
}

// NewEvent builds an outbox row with a fresh UUIDv7 and UTC timestamp.
func NewEvent(aggregateType string, aggregateID uuid.UUID, subject string, payload []byte, headers map[string]string) (Event, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return Event{}, err
	}
	return Event{
		ID:            id,
		AggregateType: aggregateType,
		AggregateID:   aggregateID,
		Subject:       subject,
		Payload:       payload,
		Headers:       headers,
		CreatedAt:     time.Now().UTC(),
	}, nil
}

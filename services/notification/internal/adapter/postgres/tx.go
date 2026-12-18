package postgres

import (
	"context"
	"encoding/json"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/services/notification/internal/adapter/postgres/sqlc"
	"github.com/rohmantr/saga-pattern/services/notification/internal/domain"
)

type tx struct {
	q *sqlc.Queries
}

func (t *tx) InsertNotification(ctx context.Context, n domain.Notification) (bool, error) {
	rows, err := t.q.InsertNotification(ctx, sqlc.InsertNotificationParams{
		ID:                n.ID,
		EventID:           n.EventID,
		EventType:         n.EventType,
		TransferID:        n.TransferID,
		Status:            string(n.Status),
		SenderAccountID:   n.SenderAccountID,
		ReceiverAccountID: n.ReceiverAccountID,
		AmountMinor:       int64(n.Amount),
		Currency:          n.Currency,
		Reason:            n.Reason,
		Attempts:          int64(n.Attempts),
		NextAttemptAt:     n.NextAttemptAt,
		CreatedAt:         n.CreatedAt,
	})
	if err != nil {
		return false, err
	}
	return rows > 0, nil
}

func (t *tx) InsertOutbox(ctx context.Context, e outbox.Event) error {
	headers := []byte("{}")
	if len(e.Headers) > 0 {
		raw, err := json.Marshal(e.Headers)
		if err != nil {
			return err
		}
		headers = raw
	}
	return t.q.InsertOutbox(ctx, sqlc.InsertOutboxParams{
		ID:            e.ID,
		AggregateType: e.AggregateType,
		AggregateID:   e.AggregateID,
		Subject:       e.Subject,
		Payload:       e.Payload,
		Headers:       headers,
		CreatedAt:     e.CreatedAt,
	})
}

func (t *tx) InsertProcessedEvent(ctx context.Context, consumer string, eventID uuid.UUID) (bool, error) {
	rows, err := t.q.InsertProcessedEvent(ctx, sqlc.InsertProcessedEventParams{
		Consumer: consumer,
		EventID:  eventID,
	})
	if err != nil {
		return false, err
	}
	return rows > 0, nil
}

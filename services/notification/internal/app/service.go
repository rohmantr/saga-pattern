package app

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/idempotency"
	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/services/notification/internal/domain"
)

type Service struct {
	store   Store
	breaker *breaker
}

// New builds the service; breakerCooldown is how long delivery is held after a
// target fails consecutively.
func New(store Store, breakerCooldown time.Duration) *Service {
	return &Service{store: store, breaker: newBreaker(breakerCooldown)}
}

// HandleTransferResult stores exactly one PENDING notification per
// transfer.completed / transfer.failed event.
func (s *Service) HandleTransferResult() idempotency.Handler[Tx] {
	return func(ctx context.Context, tx Tx, ev idempotency.Event) ([]outbox.Event, idempotency.Outcome, error) {
		n, err := notificationFrom(ev)
		if err != nil {
			return nil, idempotency.OutcomePoison, err
		}
		id, err := domain.NewID()
		if err != nil {
			return nil, idempotency.OutcomeRetryable, err
		}
		n.ID = id
		n.Status = domain.StatusPending
		n.NextAttemptAt = time.Now().UTC()
		n.CreatedAt = n.NextAttemptAt
		inserted, err := tx.InsertNotification(ctx, n)
		if err != nil {
			return nil, idempotency.OutcomeRetryable, fmt.Errorf("notification: insert: %w", err)
		}
		if !inserted {
			return nil, idempotency.OutcomeOK, nil
		}
		return nil, idempotency.OutcomeOK, nil
	}
}

func notificationFrom(ev idempotency.Event) (domain.Notification, error) {
	n := domain.Notification{EventID: ev.ID, EventType: ev.Type}
	var (
		transferID string
		err        error
	)
	switch ev.Type {
	case domain.EventTransferCompleted:
		var m pb.TransferCompleted
		if err = proto.Unmarshal(ev.Payload, &m); err != nil {
			return n, fmt.Errorf("notification: decode transfer.completed: %w", err)
		}
		transferID = m.GetTransferId()
		n.Amount = money.Amount(m.GetAmountMinor())
		n.Currency = m.GetCurrency()
		if n.SenderAccountID, err = accountID(m.GetSenderAccountId()); err != nil {
			return n, err
		}
		if n.ReceiverAccountID, err = accountID(m.GetReceiverAccountId()); err != nil {
			return n, err
		}
	case domain.EventTransferFailed:
		var m pb.TransferFailed
		if err = proto.Unmarshal(ev.Payload, &m); err != nil {
			return n, fmt.Errorf("notification: decode transfer.failed: %w", err)
		}
		transferID = m.GetTransferId()
		n.Reason = m.GetFailureReason()
		if n.Reason == "" {
			n.Reason = m.GetReason()
		}
		n.Amount = money.Amount(m.GetAmountMinor())
		n.Currency = m.GetCurrency()
		if n.SenderAccountID, err = accountID(m.GetSenderAccountId()); err != nil {
			return n, err
		}
		if n.ReceiverAccountID, err = accountID(m.GetReceiverAccountId()); err != nil {
			return n, err
		}
	default:
		return n, fmt.Errorf("notification: unsupported event type %q", ev.Type)
	}
	id, err := uuid.Parse(transferID)
	if err != nil || id == uuid.Nil {
		return n, fmt.Errorf("notification: invalid transfer_id %q", transferID)
	}
	n.TransferID = id
	return n, nil
}

// accountID accepts an empty id (older producers omit it) and rejects a
// malformed one instead of silently storing a different account.
func accountID(raw string) (uuid.UUID, error) {
	if raw == "" {
		return uuid.Nil, nil
	}
	id, err := uuid.Parse(raw)
	if err != nil {
		return uuid.Nil, fmt.Errorf("notification: invalid account id %q", raw)
	}
	return id, nil
}

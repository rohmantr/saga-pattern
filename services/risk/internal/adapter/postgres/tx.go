package postgres

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/services/risk/internal/adapter/postgres/sqlc"
	"github.com/rohmantr/saga-pattern/services/risk/internal/domain"
)

type tx struct {
	q *sqlc.Queries
}

func (t *tx) LockSenderAccount(ctx context.Context, senderID uuid.UUID) error {
	return t.q.LockRiskAccount(ctx, senderID.String())
}

func (t *tx) ApprovedToday(ctx context.Context, senderID uuid.UUID) (money.Amount, error) {
	sum, err := t.q.SumApprovedToday(ctx, senderID)
	return money.Amount(sum), err
}

func (t *tx) DecisionsSince(ctx context.Context, senderID uuid.UUID, since time.Time) (int64, error) {
	return t.q.CountDecisionsSince(ctx, sqlc.CountDecisionsSinceParams{
		SenderAccountID: senderID,
		CreatedAt:       since,
	})
}

func (t *tx) InsertDecision(ctx context.Context, d domain.RiskDecision) (bool, error) {
	rulesHit := d.RulesHit
	if rulesHit == nil {
		rulesHit = []string{}
	}
	rows, err := t.q.InsertDecision(ctx, sqlc.InsertDecisionParams{
		ID:              d.ID,
		TransferID:      d.TransferID,
		SenderAccountID: d.SenderAccountID,
		AmountMinor:     int64(d.Amount),
		Currency:        string(d.Currency),
		Decision:        string(d.Decision),
		ReasonCode:      d.ReasonCode,
		RulesHit:        rulesHit,
		CreatedAt:       d.CreatedAt,
	})
	if err != nil {
		return false, err
	}
	return rows > 0, nil
}

func (t *tx) ListRules(ctx context.Context) ([]domain.RiskRule, error) {
	rows, err := t.q.ListRules(ctx)
	if err != nil {
		return nil, err
	}
	return toRules(rows), nil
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

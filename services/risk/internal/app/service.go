package app

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"github.com/rohmantr/saga-pattern/pkg/audit"
	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/idempotency"
	"github.com/rohmantr/saga-pattern/pkg/metrics"
	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/services/risk/internal/domain"
)

const riskProducer = "risk-service"

type Service struct {
	store Store
}

func New(store Store) *Service { return &Service{store: store} }

// HandleTransferInitiated records exactly one risk decision per transfer,
// reading the rules from risk_rules on every event and rejecting with the
// canonical reason of the first breached rule.
func (s *Service) HandleTransferInitiated() idempotency.Handler[Tx] {
	return func(ctx context.Context, tx Tx, ev idempotency.Event) ([]outbox.Event, idempotency.Outcome, error) {
		var in pb.TransferInitiated
		if err := proto.Unmarshal(ev.Payload, &in); err != nil {
			return nil, idempotency.OutcomePoison, fmt.Errorf("risk: decode transfer.initiated: %w", err)
		}
		transferID, err := uuid.Parse(in.GetTransferId())
		if err != nil {
			return nil, idempotency.OutcomePoison, fmt.Errorf("risk: invalid transfer_id: %w", err)
		}
		senderID, err := uuid.Parse(in.GetSenderAccountId())
		if err != nil || senderID == uuid.Nil {
			return nil, idempotency.OutcomePoison, fmt.Errorf("risk: invalid sender_account_id: %w", err)
		}
		amount := money.Amount(in.GetAmountMinor())
		if amount.IsNegative() || amount == 0 {
			return nil, idempotency.OutcomePoison, errors.New("risk: amount_minor must be > 0")
		}
		currency := domain.Currency(in.GetCurrency())
		if currency == "" {
			currency = domain.CurrencyIDR
		}
		decisionID, err := domain.NewID()
		if err != nil {
			return nil, idempotency.OutcomeRetryable, err
		}
		// Serialize decisions per sender so parallel transfers cannot both fit
		// under the remaining daily budget.
		if err := tx.LockSenderAccount(ctx, senderID); err != nil {
			return nil, idempotency.OutcomeRetryable, fmt.Errorf("risk: lock sender account: %w", err)
		}
		rows, err := tx.ListRules(ctx)
		if err != nil {
			return nil, idempotency.OutcomeRetryable, fmt.Errorf("risk: load rules: %w", err)
		}
		rules := loadRules(rows)
		var spentToday money.Amount
		if rules.dailyLimit != nil {
			spentToday, err = tx.ApprovedToday(ctx, senderID)
			if err != nil {
				return nil, idempotency.OutcomeRetryable, fmt.Errorf("risk: sum approved today: %w", err)
			}
		}
		var recentCount int64
		if rules.velocity != nil {
			since := time.Now().UTC().Add(-time.Duration(rules.velocity.WindowSeconds) * time.Second)
			recentCount, err = tx.DecisionsSince(ctx, senderID, since)
			if err != nil {
				return nil, idempotency.OutcomeRetryable, fmt.Errorf("risk: count recent decisions: %w", err)
			}
		}
		rulesHit := rules.breached(amount, spentToday, recentCount)
		decision := domain.RiskDecision{
			ID:              decisionID,
			TransferID:      transferID,
			SenderAccountID: senderID,
			Amount:          amount,
			Currency:        currency,
			Decision:        domain.DecisionApproved,
			RulesHit:        rulesHit,
			CreatedAt:       time.Now().UTC(),
		}
		if len(rulesHit) > 0 {
			decision.Decision = domain.DecisionRejected
			decision.ReasonCode = reasonFor(rulesHit)
		}
		inserted, err := tx.InsertDecision(ctx, decision)
		if err != nil {
			return nil, idempotency.OutcomeRetryable, fmt.Errorf("risk: insert decision: %w", err)
		}
		if !inserted {
			return nil, idempotency.OutcomeOK, nil
		}

		var outEv outbox.Event
		if decision.Decision == domain.DecisionRejected {
			outEv, err = buildRejected(decision, ev)
		} else {
			outEv, err = buildApproved(decision, ev)
		}
		if err != nil {
			return nil, idempotency.OutcomeRetryable, err
		}
		if err := (audit.Emitter{Producer: riskProducer}).Emit(ctx, tx, audit.Record{
			ActorType:    audit.ActorService,
			Action:       "risk.decision.recorded",
			ResourceType: "risk_decision",
			ResourceID:   decisionID.String(),
			Outcome:      audit.OutcomeSuccess,
			TraceID:      ev.TraceID,
			Metadata: map[string]string{
				"decision":    string(decision.Decision),
				"transfer_id": transferID.String(),
			},
		}); err != nil {
			return nil, idempotency.OutcomeRetryable, fmt.Errorf("risk: audit: %w", err)
		}
		metrics.IncRiskDecision(string(decision.Decision), decision.ReasonCode)
		return []outbox.Event{outEv}, idempotency.OutcomeOK, nil
	}
}

func buildApproved(decision domain.RiskDecision, ev idempotency.Event) (outbox.Event, error) {
	evID, err := domain.NewID()
	if err != nil {
		return outbox.Event{}, err
	}
	_, raw, err := eventbus.NewEnvelope(
		evID,
		"risk.approved",
		1,
		riskProducer,
		decision.TransferID,
		decision.TransferID,
		ev.ID.String(),
		ev.TraceID,
		&pb.RiskApproved{
			TransferId: decision.TransferID.String(),
			DecisionId: decision.ID.String(),
		},
	)
	if err != nil {
		return outbox.Event{}, err
	}
	out, err := outbox.NewEvent("risk", decision.TransferID, eventbus.SubjectRiskApproved, raw, map[string]string{
		eventbus.HeaderTraceparent:   ev.TraceID,
		eventbus.HeaderCorrelationID: decision.TransferID.String(),
	})
	if err != nil {
		return outbox.Event{}, err
	}
	out.ID = evID
	return out, nil
}

func buildRejected(decision domain.RiskDecision, ev idempotency.Event) (outbox.Event, error) {
	evID, err := domain.NewID()
	if err != nil {
		return outbox.Event{}, err
	}
	_, raw, err := eventbus.NewEnvelope(
		evID,
		"risk.rejected",
		1,
		riskProducer,
		decision.TransferID,
		decision.TransferID,
		ev.ID.String(),
		ev.TraceID,
		&pb.RiskRejected{
			TransferId: decision.TransferID.String(),
			ReasonCode: decision.ReasonCode,
		},
	)
	if err != nil {
		return outbox.Event{}, err
	}
	out, err := outbox.NewEvent("risk", decision.TransferID, eventbus.SubjectRiskRejected, raw, map[string]string{
		eventbus.HeaderTraceparent:   ev.TraceID,
		eventbus.HeaderCorrelationID: decision.TransferID.String(),
	})
	if err != nil {
		return outbox.Event{}, err
	}
	out.ID = evID
	return out, nil
}

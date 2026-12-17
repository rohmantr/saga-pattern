package app

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/idempotency"
	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/domain"
)

// EventHandler returns an idempotent consumer handler for ledger saga commands.
func (s *Service) EventHandler() idempotency.Handler[Tx] {
	return func(ctx context.Context, tx Tx, ev idempotency.Event) ([]outbox.Event, idempotency.Outcome, error) {
		switch ev.Subject {
		case eventbus.SubjectLedgerHoldRequested:
			return s.handleHoldRequested(ctx, tx, ev)
		case eventbus.SubjectLedgerCaptureRequested:
			return s.handleCaptureRequested(ctx, tx, ev)
		default:
			return nil, idempotency.OutcomePoison, fmt.Errorf("ledger: unknown subject %q", ev.Subject)
		}
	}
}

func (s *Service) handleHoldRequested(ctx context.Context, tx Tx, ev idempotency.Event) ([]outbox.Event, idempotency.Outcome, error) {
	var in pb.LedgerHoldRequested
	if err := proto.Unmarshal(ev.Payload, &in); err != nil {
		return nil, idempotency.OutcomePoison, fmt.Errorf("ledger: decode hold.requested: %w", err)
	}
	transferID, err := uuid.Parse(in.GetTransferId())
	if err != nil {
		return nil, idempotency.OutcomePoison, fmt.Errorf("ledger: invalid transfer_id: %w", err)
	}
	senderID, err := uuid.Parse(in.GetSenderAccountId())
	if err != nil {
		return nil, idempotency.OutcomePoison, fmt.Errorf("ledger: invalid sender_account_id: %w", err)
	}
	receiverID, err := uuid.Parse(in.GetReceiverAccountId())
	if err != nil {
		return nil, idempotency.OutcomePoison, fmt.Errorf("ledger: invalid receiver_account_id: %w", err)
	}
	ownerID, err := uuid.Parse(in.GetOwnerId())
	if err != nil || ownerID == uuid.Nil {
		return nil, idempotency.OutcomePoison, fmt.Errorf("ledger: invalid owner_id: %w", err)
	}

	hold, err := s.HoldTx(ctx, tx, HoldInput{
		TransferID: transferID,
		SenderID:   senderID,
		ReceiverID: receiverID,
		OwnerID:    ownerID,
		Amount:     money.Amount(in.GetAmountMinor()),
		Fee:        money.Amount(in.GetFeeAmountMinor()),
	})
	if err != nil {
		if reason, ok := holdFailureReason(err); ok {
			outEv, buildErr := buildLedgerEvent(transferID, ev.ID.String(), ev.TraceID,
				eventbus.SubjectLedgerHoldFailed, "ledger.hold.failed",
				&pb.LedgerHoldFailed{TransferId: transferID.String(), Reason: reason})
			if buildErr != nil {
				return nil, idempotency.OutcomeRetryable, buildErr
			}
			return []outbox.Event{outEv}, idempotency.OutcomeBusiness, nil
		}
		return nil, idempotency.OutcomeRetryable, err
	}

	outEv, err := buildLedgerEvent(transferID, ev.ID.String(), ev.TraceID,
		eventbus.SubjectLedgerFundsHeld, "ledger.funds.held",
		&pb.LedgerFundsHeld{TransferId: transferID.String(), HoldId: hold.ID.String()})
	if err != nil {
		return nil, idempotency.OutcomeRetryable, err
	}
	return []outbox.Event{outEv}, idempotency.OutcomeOK, nil
}

func (s *Service) handleCaptureRequested(ctx context.Context, tx Tx, ev idempotency.Event) ([]outbox.Event, idempotency.Outcome, error) {
	var in pb.LedgerCaptureRequested
	if err := proto.Unmarshal(ev.Payload, &in); err != nil {
		return nil, idempotency.OutcomePoison, fmt.Errorf("ledger: decode capture.requested: %w", err)
	}
	transferID, err := uuid.Parse(in.GetTransferId())
	if err != nil {
		return nil, idempotency.OutcomePoison, fmt.Errorf("ledger: invalid transfer_id: %w", err)
	}
	receiverID, err := uuid.Parse(in.GetReceiverAccountId())
	if err != nil {
		return nil, idempotency.OutcomePoison, fmt.Errorf("ledger: invalid receiver_account_id: %w", err)
	}

	txn, err := s.CaptureTx(ctx, tx, transferID, receiverID)
	if err != nil {
		if reason, ok := captureFailureReason(err); ok {
			outEv, buildErr := buildLedgerEvent(transferID, ev.ID.String(), ev.TraceID,
				eventbus.SubjectLedgerCaptureFailed, "ledger.capture.failed",
				&pb.LedgerCaptureFailed{TransferId: transferID.String(), Reason: reason})
			if buildErr != nil {
				return nil, idempotency.OutcomeRetryable, buildErr
			}
			return []outbox.Event{outEv}, idempotency.OutcomeBusiness, nil
		}
		return nil, idempotency.OutcomeRetryable, err
	}

	outEv, err := buildLedgerEvent(transferID, ev.ID.String(), ev.TraceID,
		eventbus.SubjectLedgerTransferCaptured, "ledger.transfer.captured",
		&pb.LedgerTransferCaptured{TransferId: transferID.String(), LedgerTxId: txn.ID.String()})
	if err != nil {
		return nil, idempotency.OutcomeRetryable, err
	}
	return []outbox.Event{outEv}, idempotency.OutcomeOK, nil
}

func buildLedgerEvent(transferID uuid.UUID, causationID, traceID, subject, eventType string, msg proto.Message) (outbox.Event, error) {
	evID, err := domain.NewID()
	if err != nil {
		return outbox.Event{}, err
	}
	_, raw, err := eventbus.NewEnvelope(evID, eventType, 1, ledgerProducer, transferID, transferID, causationID, traceID, msg)
	if err != nil {
		return outbox.Event{}, err
	}
	ev, err := outbox.NewEvent("ledger", transferID, subject, raw, map[string]string{
		eventbus.HeaderTraceparent:   traceID,
		eventbus.HeaderCorrelationID: transferID.String(),
	})
	if err != nil {
		return outbox.Event{}, err
	}
	ev.ID = evID
	return ev, nil
}

func holdFailureReason(err error) (string, bool) {
	switch {
	case errors.Is(err, domain.ErrInsufficientFunds):
		return "INSUFFICIENT_FUNDS", true
	case errors.Is(err, domain.ErrAccountNotActive):
		return "ACCOUNT_NOT_ACTIVE", true
	case errors.Is(err, domain.ErrNotFound):
		return "ACCOUNT_NOT_FOUND", true
	case errors.Is(err, domain.ErrUnauthorizedOwner):
		return "ACCOUNT_NOT_OWNED", true
	case errors.Is(err, domain.ErrCurrencyMismatch):
		return "CURRENCY_MISMATCH", true
	case errors.Is(err, domain.ErrSelfTransfer):
		return "SAME_ACCOUNT", true
	case errors.Is(err, domain.ErrInvalidAmount), errors.Is(err, domain.ErrInvalidFee):
		return "VALIDATION_ERROR", true
	default:
		return "", false
	}
}

func captureFailureReason(err error) (string, bool) {
	switch {
	case errors.Is(err, domain.ErrNotFound), errors.Is(err, domain.ErrHoldNotFound):
		return "HOLD_NOT_FOUND", true
	case errors.Is(err, domain.ErrHoldReleased):
		return "HOLD_RELEASED", true
	case errors.Is(err, domain.ErrAccountNotActive):
		return "ACCOUNT_NOT_ACTIVE", true
	case errors.Is(err, domain.ErrInsufficientFunds):
		return "INSUFFICIENT_FUNDS", true
	case errors.Is(err, domain.ErrCurrencyMismatch):
		return "CURRENCY_MISMATCH", true
	case errors.Is(err, domain.ErrSelfTransfer):
		return "SAME_ACCOUNT", true
	default:
		return "", false
	}
}

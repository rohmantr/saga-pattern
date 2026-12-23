package app

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/idempotency"
	"github.com/rohmantr/saga-pattern/pkg/metrics"
	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/pkg/reason"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/domain"
)

// ledgerConsumer is the durable name of the ledger saga consumer.
const ledgerConsumer = "ledger-saga"

func (s *Service) EventHandler() idempotency.Handler[Tx] {
	return func(ctx context.Context, tx Tx, ev idempotency.Event) ([]outbox.Event, idempotency.Outcome, error) {
		switch ev.Subject {
		case eventbus.SubjectLedgerHoldRequested:
			return s.handleHoldRequested(ctx, tx, ev)
		case eventbus.SubjectLedgerCaptureRequested:
			return s.handleCaptureRequested(ctx, tx, ev)
		case eventbus.SubjectLedgerReleaseRequested:
			return s.handleReleaseRequested(ctx, tx, ev)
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

	expiresAt, valid := holdExpiry(in.GetExpiresAt())
	var hold domain.Hold
	var holdErr error
	if !valid {
		holdErr = domain.ErrHoldExpired
	} else {
		hold, holdErr = s.HoldTx(ctx, tx, HoldInput{
			TransferID: transferID,
			SenderID:   senderID,
			ReceiverID: receiverID,
			OwnerID:    ownerID,
			Amount:     money.Amount(in.GetAmountMinor()),
			Fee:        money.Amount(in.GetFeeAmountMinor()),
			ExpiresAt:  expiresAt,
		})
	}
	if holdErr != nil {
		if code, ok := holdFailureReason(holdErr); ok {
			outEv, buildErr := buildLedgerEvent(ctx, transferID, ev.ID.String(), ev.TraceID,
				eventbus.SubjectLedgerHoldFailed, "ledger.hold.failed",
				&pb.LedgerHoldFailed{TransferId: transferID.String(), Reason: code})
			if buildErr != nil {
				return nil, idempotency.OutcomeRetryable, buildErr
			}
			return []outbox.Event{outEv}, idempotency.OutcomeBusiness, nil
		}
		return nil, idempotency.OutcomeRetryable, holdErr
	}

	outEv, err := buildLedgerEvent(ctx, transferID, ev.ID.String(), ev.TraceID,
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
			outEv, buildErr := buildLedgerEvent(ctx, transferID, ev.ID.String(), ev.TraceID,
				eventbus.SubjectLedgerCaptureFailed, "ledger.capture.failed",
				&pb.LedgerCaptureFailed{TransferId: transferID.String(), Reason: reason})
			if buildErr != nil {
				return nil, idempotency.OutcomeRetryable, buildErr
			}
			return []outbox.Event{outEv}, idempotency.OutcomeBusiness, nil
		}
		return nil, idempotency.OutcomeRetryable, err
	}

	outEv, err := buildLedgerEvent(ctx, transferID, ev.ID.String(), ev.TraceID,
		eventbus.SubjectLedgerTransferCaptured, "ledger.transfer.captured",
		&pb.LedgerTransferCaptured{TransferId: transferID.String(), LedgerTxId: txn.ID.String()})
	if err != nil {
		return nil, idempotency.OutcomeRetryable, err
	}
	return []outbox.Event{outEv}, idempotency.OutcomeOK, nil
}

func buildLedgerEvent(ctx context.Context, transferID uuid.UUID, causationID, traceID, subject, eventType string, msg proto.Message) (outbox.Event, error) {
	evID, err := domain.NewID()
	if err != nil {
		return outbox.Event{}, err
	}
	_, raw, err := eventbus.NewEnvelope(evID, eventType, 1, ledgerProducer, transferID, transferID, causationID, traceID, msg)
	if err != nil {
		return outbox.Event{}, err
	}
	ev, err := outbox.NewEvent("ledger", transferID, subject, raw, eventbus.TraceHeaders(ctx, transferID.String()))
	if err != nil {
		return outbox.Event{}, err
	}
	ev.ID = evID
	return ev, nil
}

func holdFailureReason(err error) (string, bool) {
	switch {
	case errors.Is(err, domain.ErrInsufficientFunds):
		return reason.InsufficientFunds, true
	case errors.Is(err, domain.ErrAccountNotActive):
		return reason.AccountNotActive, true
	case errors.Is(err, domain.ErrNotFound):
		return reason.AccountNotFound, true
	case errors.Is(err, domain.ErrUnauthorizedOwner):
		return reason.AccountNotOwned, true
	case errors.Is(err, domain.ErrCurrencyMismatch):
		return reason.CurrencyMismatch, true
	case errors.Is(err, domain.ErrSelfTransfer):
		return reason.SameAccount, true
	case errors.Is(err, domain.ErrHoldExpired):
		return reason.HoldExpired, true
	case errors.Is(err, domain.ErrHoldReleased), errors.Is(err, domain.ErrHoldCaptured):
		return reason.HoldReleased, true
	case errors.Is(err, domain.ErrInvalidAmount), errors.Is(err, domain.ErrInvalidFee):
		return reason.ValidationError, true
	default:
		return "", false
	}
}

func captureFailureReason(err error) (string, bool) {
	switch {
	case errors.Is(err, domain.ErrNotFound), errors.Is(err, domain.ErrHoldNotFound):
		return reason.HoldNotFound, true
	case errors.Is(err, domain.ErrHoldReleased):
		return reason.HoldReleased, true
	case errors.Is(err, domain.ErrHoldExpired):
		return reason.HoldExpired, true
	case errors.Is(err, domain.ErrAccountNotActive):
		return reason.AccountNotActive, true
	case errors.Is(err, domain.ErrInsufficientFunds):
		return reason.InsufficientFunds, true
	case errors.Is(err, domain.ErrCurrencyMismatch):
		return reason.CurrencyMismatch, true
	case errors.Is(err, domain.ErrSelfTransfer):
		return reason.SameAccount, true
	default:
		return "", false
	}
}

// holdExpiry parses the deadline from hold.requested; empty means "use the TTL".
func holdExpiry(raw string) (time.Time, bool) {
	if raw == "" {
		return time.Time{}, true
	}
	at, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, false
	}
	at = at.UTC()
	if !at.After(time.Now().UTC()) {
		return time.Time{}, false
	}
	return at, true
}

func (s *Service) handleReleaseRequested(ctx context.Context, tx Tx, ev idempotency.Event) ([]outbox.Event, idempotency.Outcome, error) {
	var in pb.LedgerReleaseRequested
	if err := proto.Unmarshal(ev.Payload, &in); err != nil {
		return nil, idempotency.OutcomePoison, fmt.Errorf("ledger: decode release.requested: %w", err)
	}
	transferID, err := uuid.Parse(in.GetTransferId())
	if err != nil {
		return nil, idempotency.OutcomePoison, fmt.Errorf("ledger: invalid transfer_id: %w", err)
	}
	code := in.GetReason()
	if code == "" {
		code = reason.HoldReleased
	}
	hold, released, err := s.ReleaseTx(ctx, tx, transferID, code)
	if err != nil {
		return nil, idempotency.OutcomeRetryable, fmt.Errorf("ledger: release %s: %w", transferID, err)
	}
	if !released {
		if hold.Status == domain.HoldStatusCaptured {
			metrics.IncStaleEvent(ledgerConsumer, ev.Type)
		}
		return nil, idempotency.OutcomeOK, nil
	}
	outEv, err := buildLedgerEvent(ctx, transferID, ev.ID.String(), ev.TraceID,
		eventbus.SubjectLedgerFundsReleased, "ledger.funds.released",
		&pb.LedgerFundsReleased{TransferId: transferID.String(), HoldId: hold.ID.String()})
	if err != nil {
		return nil, idempotency.OutcomeRetryable, err
	}
	return []outbox.Event{outEv}, idempotency.OutcomeOK, nil
}

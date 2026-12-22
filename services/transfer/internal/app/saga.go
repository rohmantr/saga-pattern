package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"github.com/rohmantr/saga-pattern/pkg/audit"
	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/idempotency"
	"github.com/rohmantr/saga-pattern/pkg/metrics"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/domain"
)

const transferProducer = "transfer-service"

func writeTransferInitiated(ctx context.Context, tx outbox.Tx, tr domain.Transfer) error {
	evID, err := domain.NewID()
	if err != nil {
		return err
	}
	note := ""
	if tr.Note != nil {
		note = *tr.Note
	}
	_, raw, err := eventbus.NewEnvelope(
		evID,
		"transfer.initiated",
		1,
		transferProducer,
		tr.ID,
		tr.ID,
		"",
		tr.TraceID,
		&pb.TransferInitiated{
			TransferId:        tr.ID.String(),
			UserId:            tr.UserID.String(),
			SenderAccountId:   tr.SenderAccountID.String(),
			ReceiverAccountId: tr.ReceiverAccountID.String(),
			AmountMinor:       int64(tr.Amount),
			Currency:          string(tr.Currency),
			Note:              note,
			TraceId:           tr.TraceID,
		},
	)
	if err != nil {
		return err
	}
	ev, err := outbox.NewEvent(
		"transfer",
		tr.ID,
		eventbus.SubjectTransferInitiated,
		raw,
		traceHeaders(ctx, tr.ID),
	)
	if err != nil {
		return err
	}
	ev.ID = evID
	return (outbox.Writer{}).Write(ctx, tx, ev)
}

// SagaHandler handles risk and ledger events; consumer names the durable the
// event arrived on so stale_event_total matches TRD labels.
func (s *Service) SagaHandler(consumer string, log *slog.Logger) idempotency.Handler[Tx] {
	return func(ctx context.Context, tx Tx, ev idempotency.Event) ([]outbox.Event, idempotency.Outcome, error) {
		transferID, sagaEv, code, err := decodeSagaEvent(ev)
		if err != nil {
			return nil, idempotency.OutcomePoison, err
		}
		tr, err := tx.LockTransfer(ctx, transferID)
		if err != nil {
			if errors.Is(err, domain.ErrNotFound) {
				return nil, idempotency.OutcomePoison, err
			}
			return nil, idempotency.OutcomeRetryable, err
		}
		outEvents, res, err := s.applySagaEvent(ctx, tx, tr, sagaEv, code, ev.ID.String())
		if err != nil {
			return nil, idempotency.OutcomeRetryable, err
		}
		if res.Stale {
			metrics.IncStaleEvent(consumer, ev.Type)
			if log != nil {
				log.WarnContext(ctx, "stale saga event ignored",
					"status", string(tr.Status),
					"event_type", ev.Type,
				)
			}
			return nil, idempotency.OutcomeOK, nil
		}
		outcome := idempotency.OutcomeOK
		if res.NextStatus == domain.StatusFailed {
			outcome = idempotency.OutcomeBusiness
		}
		return outEvents, outcome, nil
	}
}

// applySagaEvent writes the transition, history, audit, and commands; the saga
// consumer and the timeout worker share it so the TRD table has one implementation.
func (s *Service) applySagaEvent(ctx context.Context, tx Tx, tr domain.Transfer, sagaEv domain.SagaEvent, code, causationID string) ([]outbox.Event, domain.TransitionResult, error) {
	start := time.Now()
	res := domain.Transition(tr.Status, sagaEv, code)
	if res.NextStatus == domain.StatusCompleted || res.NextStatus == domain.StatusFailed {
		metrics.IncTransfer(string(res.NextStatus))
		metrics.ObserveTransferE2E(time.Since(tr.CreatedAt), string(res.NextStatus))
	}
	if res.Stale {
		return nil, res, nil
	}
	var failurePtr *string
	if res.FailureReason != "" {
		r := res.FailureReason
		failurePtr = &r
	}
	updated, err := tx.UpdateTransferStatus(ctx, tr.ID, tr.Version, tr.Status, res.NextStatus, failurePtr)
	if err != nil {
		return nil, res, err
	}
	if !updated {
		return nil, res, domain.ErrVersionConflict
	}
	if err := tx.InsertStatusChange(ctx, domain.StatusChange{
		TransferID: tr.ID,
		FromStatus: &tr.Status,
		ToStatus:   res.NextStatus,
		Reason:     failurePtr,
	}); err != nil {
		return nil, res, err
	}
	if err := (audit.Emitter{Producer: transferProducer}).Emit(ctx, tx, audit.Record{
		ActorType:    audit.ActorService,
		ActorID:      tr.UserID,
		Action:       "transfer.status_changed",
		ResourceType: "transfer",
		ResourceID:   tr.ID.String(),
		Outcome:      audit.OutcomeSuccess,
		TraceID:      tr.TraceID,
		Metadata: map[string]string{
			"from": string(tr.Status),
			"to":   string(res.NextStatus),
		},
	}); err != nil {
		return nil, res, err
	}
	outEvents, err := buildSagaCommands(ctx, tr, causationID, res)
	if err != nil {
		return nil, res, err
	}
	metrics.ObserveSagaStep(string(sagaEv), time.Since(start))
	return outEvents, res, nil
}

func decodeSagaEvent(ev idempotency.Event) (uuid.UUID, domain.SagaEvent, string, error) {
	switch ev.Subject {
	case eventbus.SubjectRiskApproved:
		var m pb.RiskApproved
		if err := proto.Unmarshal(ev.Payload, &m); err != nil {
			return uuid.Nil, "", "", fmt.Errorf("decode risk.approved: %w", err)
		}
		id, err := uuid.Parse(m.GetTransferId())
		return id, domain.EventRiskApproved, "", err
	case eventbus.SubjectRiskRejected:
		var m pb.RiskRejected
		if err := proto.Unmarshal(ev.Payload, &m); err != nil {
			return uuid.Nil, "", "", fmt.Errorf("decode risk.rejected: %w", err)
		}
		id, err := uuid.Parse(m.GetTransferId())
		return id, domain.EventRiskRejected, m.GetReasonCode(), err
	case eventbus.SubjectLedgerFundsHeld:
		var m pb.LedgerFundsHeld
		if err := proto.Unmarshal(ev.Payload, &m); err != nil {
			return uuid.Nil, "", "", fmt.Errorf("decode ledger.funds.held: %w", err)
		}
		id, err := uuid.Parse(m.GetTransferId())
		return id, domain.EventLedgerFundsHeld, "", err
	case eventbus.SubjectLedgerHoldFailed:
		var m pb.LedgerHoldFailed
		if err := proto.Unmarshal(ev.Payload, &m); err != nil {
			return uuid.Nil, "", "", fmt.Errorf("decode ledger.hold.failed: %w", err)
		}
		id, err := uuid.Parse(m.GetTransferId())
		return id, domain.EventLedgerHoldFailed, m.GetReason(), err
	case eventbus.SubjectLedgerTransferCaptured:
		var m pb.LedgerTransferCaptured
		if err := proto.Unmarshal(ev.Payload, &m); err != nil {
			return uuid.Nil, "", "", fmt.Errorf("decode ledger.transfer.captured: %w", err)
		}
		id, err := uuid.Parse(m.GetTransferId())
		return id, domain.EventLedgerTransferCaptured, "", err
	case eventbus.SubjectLedgerCaptureFailed:
		var m pb.LedgerCaptureFailed
		if err := proto.Unmarshal(ev.Payload, &m); err != nil {
			return uuid.Nil, "", "", fmt.Errorf("decode ledger.capture.failed: %w", err)
		}
		id, err := uuid.Parse(m.GetTransferId())
		return id, domain.EventLedgerCaptureFailed, m.GetReason(), err
	default:
		return uuid.Nil, "", "", fmt.Errorf("unknown saga subject %q", ev.Subject)
	}
}

func buildSagaCommands(ctx context.Context, tr domain.Transfer, causationID string, res domain.TransitionResult) ([]outbox.Event, error) {
	out := make([]outbox.Event, 0, len(res.Commands))
	for _, cmd := range res.Commands {
		var (
			subject   string
			eventType string
			msg       proto.Message
		)
		switch cmd {
		case domain.CmdHoldRequested:
			subject = eventbus.SubjectLedgerHoldRequested
			eventType = "ledger.hold.requested"
			msg = &pb.LedgerHoldRequested{
				TransferId:        tr.ID.String(),
				SenderAccountId:   tr.SenderAccountID.String(),
				ReceiverAccountId: tr.ReceiverAccountID.String(),
				AmountMinor:       int64(tr.Amount),
				FeeAmountMinor:    int64(tr.FeeAmount),
				ExpiresAt:         tr.DeadlineAt.UTC().Format(time.RFC3339),
				OwnerId:           tr.UserID.String(),
			}
		case domain.CmdCaptureRequested:
			subject = eventbus.SubjectLedgerCaptureRequested
			eventType = "ledger.capture.requested"
			msg = &pb.LedgerCaptureRequested{
				TransferId:        tr.ID.String(),
				ReceiverAccountId: tr.ReceiverAccountID.String(),
			}
		case domain.CmdReleaseRequested:
			subject = eventbus.SubjectLedgerReleaseRequested
			eventType = "ledger.release.requested"
			msg = &pb.LedgerReleaseRequested{
				TransferId: tr.ID.String(),
				Reason:     res.FailureReason,
			}
		case domain.CmdTransferCompleted:
			subject = eventbus.SubjectTransferCompleted
			eventType = "transfer.completed"
			msg = &pb.TransferCompleted{
				TransferId:        tr.ID.String(),
				SenderAccountId:   tr.SenderAccountID.String(),
				ReceiverAccountId: tr.ReceiverAccountID.String(),
				AmountMinor:       int64(tr.Amount),
				Currency:          string(tr.Currency),
			}
		case domain.CmdTransferFailed:
			subject = eventbus.SubjectTransferFailed
			eventType = "transfer.failed"
			msg = &pb.TransferFailed{
				TransferId:        tr.ID.String(),
				Reason:            res.FailureReason,
				FailureReason:     res.FailureReason,
				SenderAccountId:   tr.SenderAccountID.String(),
				ReceiverAccountId: tr.ReceiverAccountID.String(),
				AmountMinor:       int64(tr.Amount),
				Currency:          string(tr.Currency),
			}
		default:
			continue
		}
		evID, err := domain.NewID()
		if err != nil {
			return nil, err
		}
		_, raw, err := eventbus.NewEnvelope(evID, eventType, 1, transferProducer, tr.ID, tr.ID, causationID, tr.TraceID, msg)
		if err != nil {
			return nil, err
		}
		ev, err := outbox.NewEvent("transfer", tr.ID, subject, raw, traceHeaders(ctx, tr.ID))
		if err != nil {
			return nil, err
		}
		ev.ID = evID
		out = append(out, ev)
	}
	return out, nil
}

// traceHeaders persists the real W3C traceparent from ctx, not the request id
// that still lives in the envelope's trace_id field.
func traceHeaders(ctx context.Context, corrID uuid.UUID) map[string]string {
	return eventbus.TraceHeaders(ctx, corrID.String())
}

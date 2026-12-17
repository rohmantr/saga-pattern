package app

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/idempotency"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/domain"
)

// RiskStubHandler auto-approves transfer.initiated events in dev/stub profiles.
//
// TODO(BND-022): remove risk-stub when risk-service lands in M5.
func RiskStubHandler() idempotency.Handler[Tx] {
	return func(_ context.Context, _ Tx, ev idempotency.Event) ([]outbox.Event, idempotency.Outcome, error) {
		var in pb.TransferInitiated
		if err := proto.Unmarshal(ev.Payload, &in); err != nil {
			return nil, idempotency.OutcomePoison, fmt.Errorf("risk-stub: decode transfer.initiated: %w", err)
		}
		transferID, err := uuid.Parse(in.GetTransferId())
		if err != nil {
			return nil, idempotency.OutcomePoison, fmt.Errorf("risk-stub: invalid transfer_id: %w", err)
		}
		decisionID, err := domain.NewID()
		if err != nil {
			return nil, idempotency.OutcomeRetryable, err
		}
		evID, err := domain.NewID()
		if err != nil {
			return nil, idempotency.OutcomeRetryable, err
		}
		_, raw, err := eventbus.NewEnvelope(
			evID,
			"risk.approved",
			1,
			"risk-stub",
			transferID,
			transferID,
			ev.ID.String(),
			ev.TraceID,
			&pb.RiskApproved{
				TransferId: transferID.String(),
				DecisionId: decisionID.String(),
			},
		)
		if err != nil {
			return nil, idempotency.OutcomeRetryable, err
		}
		outEv, err := outbox.NewEvent("transfer", transferID, eventbus.SubjectRiskApproved, raw, traceHeaders(ev.TraceID, transferID))
		if err != nil {
			return nil, idempotency.OutcomeRetryable, err
		}
		outEv.ID = evID
		return []outbox.Event{outEv}, idempotency.OutcomeOK, nil
	}
}

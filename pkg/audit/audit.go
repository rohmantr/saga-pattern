package audit

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
)

// ActorType classifies the actor on an audit record.
type ActorType string

const (
	ActorUser      ActorType = "USER"
	ActorAdmin     ActorType = "ADMIN"
	ActorService   ActorType = "SERVICE"
	ActorSystem    ActorType = "SYSTEM"
	ActorAnonymous ActorType = "ANONYMOUS"
)

// Outcome is the result of an audited action.
type Outcome string

const (
	OutcomeSuccess Outcome = "SUCCESS"
	OutcomeFailure Outcome = "FAILURE"
	OutcomeDenied  Outcome = "DENIED"
)

// Record is one audit record written through the outbox.
type Record struct {
	ActorType    ActorType
	ActorID      uuid.UUID
	Action       string
	ResourceType string
	ResourceID   string
	Outcome      Outcome
	IP           string
	TraceID      string
	Metadata     map[string]string
}

// Emitter writes audit.record.v1 to the outbox in the caller's transaction.
//
// TODO(BND-051): replace stub with full allowlist and secret-pattern rejection.
type Emitter struct {
	Producer string
}

// auditHeaders carries the real W3C traceparent from ctx; the business trace_id
// field on the envelope stays the request id.
func auditHeaders(ctx context.Context, r Record) map[string]string {
	h := eventbus.TraceHeaders(ctx, r.ResourceID)
	h["actor"] = string(r.ActorType)
	h["action"] = r.Action
	return h
}

// Emit inserts one audit event into the outbox. The transaction must already
// include the business effect (FR-AUD-01).
func (e Emitter) Emit(ctx context.Context, tx outbox.Tx, r Record) error {
	eventID, err := uuid.NewV7()
	if err != nil {
		return err
	}
	aggregateID := uuid.Nil
	if r.ResourceID != "" {
		aggregateID, _ = uuid.Parse(r.ResourceID)
	}
	if aggregateID == uuid.Nil && r.ActorID != uuid.Nil {
		aggregateID = r.ActorID
	}
	if aggregateID == uuid.Nil {
		aggregateID = eventID
	}
	actorID := ""
	if r.ActorID != uuid.Nil {
		actorID = r.ActorID.String()
	}
	msg := &pb.AuditRecord{
		ActorType:    string(r.ActorType),
		ActorId:      actorID,
		Action:       r.Action,
		ResourceType: r.ResourceType,
		ResourceId:   r.ResourceID,
		Outcome:      string(r.Outcome),
		Ip:           r.IP,
		TraceId:      r.TraceID,
		Metadata:     r.Metadata,
	}
	_, raw, err := eventbus.NewEnvelope(
		eventID,
		"audit.record",
		1,
		e.Producer,
		aggregateID,
		aggregateID,
		"",
		r.TraceID,
		msg,
	)
	if err != nil {
		return fmt.Errorf("audit: envelope: %w", err)
	}
	ev, err := outbox.NewEvent(
		"audit",
		aggregateID,
		eventbus.SubjectAuditRecord,
		raw,
		auditHeaders(ctx, r),
	)
	if err != nil {
		return err
	}
	ev.ID = eventID
	return outbox.Writer{}.Write(ctx, tx, ev)
}

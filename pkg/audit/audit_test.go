package audit_test

import (
	"context"
	"testing"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/audit"
	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"google.golang.org/protobuf/proto"
)

type captureTx struct {
	rows []outbox.Event
}

func (c *captureTx) InsertOutbox(_ context.Context, e outbox.Event) error {
	c.rows = append(c.rows, e)
	return nil
}

func TestEmitterWritesAuditEnvelope(t *testing.T) {
	tx := &captureTx{}
	actor := uuid.Must(uuid.NewV7())
	resID := uuid.Must(uuid.NewV7())

	err := audit.Emitter{Producer: "transfer-service"}.Emit(context.Background(), tx, audit.Record{
		ActorType:    audit.ActorUser,
		ActorID:      actor,
		Action:       "transfer.status_changed",
		ResourceType: "transfer",
		ResourceID:   resID.String(),
		Outcome:      audit.OutcomeSuccess,
		TraceID:      "trace-123",
		Metadata:     map[string]string{"to": "RISK_APPROVED"},
	})
	if err != nil {
		t.Fatalf("emit: %v", err)
	}
	if len(tx.rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(tx.rows))
	}
	row := tx.rows[0]
	if row.Subject != eventbus.SubjectAuditRecord {
		t.Errorf("subject = %q, want %q", row.Subject, eventbus.SubjectAuditRecord)
	}
	if row.AggregateID != resID {
		t.Errorf("aggregate_id = %s, want %s", row.AggregateID, resID)
	}
	env, err := eventbus.UnmarshalEnvelope(row.Payload)
	if err != nil {
		t.Fatalf("unmarshal envelope: %v", err)
	}
	var rec pb.AuditRecord
	if err := proto.Unmarshal(env.GetPayload(), &rec); err != nil {
		t.Fatalf("unmarshal audit record: %v", err)
	}
	if rec.GetAction() != "transfer.status_changed" || rec.GetActorId() != actor.String() {
		t.Errorf("record = %+v", &rec)
	}
}

package app_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/idempotency"
	"github.com/rohmantr/saga-pattern/pkg/testdb"
	"github.com/rohmantr/saga-pattern/services/risk/internal/adapter/postgres"
	"github.com/rohmantr/saga-pattern/services/risk/internal/app"
	"github.com/rohmantr/saga-pattern/services/risk/migrations"
)

type fixture struct {
	pool     *pgxpool.Pool
	store    *postgres.Store
	svc      *app.Service
	transfer uuid.UUID
	sender   uuid.UUID
	payload  []byte
}

func newFixture(t *testing.T) fixture {
	t.Helper()
	pool := testdb.Pool(t, migrations.Up)
	store := postgres.New(pool)
	transferID := uuid.Must(uuid.NewV7())
	senderID := uuid.Must(uuid.NewV7())
	payload, err := proto.Marshal(&pb.TransferInitiated{
		TransferId:      transferID.String(),
		SenderAccountId: senderID.String(),
		AmountMinor:     150_000,
		Currency:        "IDR",
	})
	if err != nil {
		t.Fatalf("marshal transfer.initiated: %v", err)
	}
	return fixture{
		pool:     pool,
		store:    store,
		svc:      app.New(store),
		transfer: transferID,
		sender:   senderID,
		payload:  payload,
	}
}

func (f fixture) event(id uuid.UUID) idempotency.Event {
	return idempotency.Event{
		ID:            id,
		Type:          "transfer.initiated",
		Producer:      "transfer-service",
		Subject:       eventbus.SubjectTransferInitiated,
		Payload:       f.payload,
		CorrelationID: f.transfer,
		TraceID:       "trace-risk",
		ReceivedAt:    time.Now(),
	}
}

// BND-022: a repeated transfer.initiated leaves exactly one decision, one
// risk.approved and one audit record.
func TestRiskHandlerDuplicateEvent(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	ev := f.event(uuid.Must(uuid.NewV7()))
	handler := f.svc.HandleTransferInitiated()

	for i := range 5 {
		res := idempotency.Run(ctx, f.store, "risk-transfer-initiated", ev, handler)
		if res.Err != nil || res.Poison || res.Skipped != (i > 0) {
			t.Fatalf("delivery %d: %+v", i, res)
		}
	}

	assertDecisionCount(t, ctx, f.pool, f.transfer, 1)
	assertOutboxCount(t, ctx, f.pool, eventbus.SubjectRiskApproved, f.transfer, 1)
	assertOutboxSubjectCount(t, ctx, f.pool, eventbus.SubjectAuditRecord, 1)
}

// BND-022: a second event with a different id for the same transfer is still
// only one decision, because decisions are idempotent per transfer.
func TestRiskHandlerDistinctEventSameTransfer(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	handler := f.svc.HandleTransferInitiated()

	for range 2 {
		res := idempotency.Run(ctx, f.store, "risk-transfer-initiated", f.event(uuid.Must(uuid.NewV7())), handler)
		if res.Err != nil || res.Poison {
			t.Fatalf("run: %+v", res)
		}
	}

	assertDecisionCount(t, ctx, f.pool, f.transfer, 1)
	assertOutboxCount(t, ctx, f.pool, eventbus.SubjectRiskApproved, f.transfer, 1)
}

// BND-022: an approval stores the decision fields and emits risk.approved with
// the decision id, causation and correlation wired to the triggering event.
func TestRiskHandlerApproval(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	ev := f.event(uuid.Must(uuid.NewV7()))
	handler := f.svc.HandleTransferInitiated()

	res := idempotency.Run(ctx, f.store, "risk-transfer-initiated", ev, handler)
	if res.Err != nil || res.Poison {
		t.Fatalf("run: %+v", res)
	}

	var decisionID uuid.UUID
	var decision, reasonCode, currency string
	var amount int64
	var sender uuid.UUID
	var rulesHit []string
	if err := f.pool.QueryRow(ctx, `
		SELECT id, decision, reason_code, rules_hit, sender_account_id, amount_minor, currency
		FROM risk_decisions WHERE transfer_id = $1`, f.transfer).
		Scan(&decisionID, &decision, &reasonCode, &rulesHit, &sender, &amount, &currency); err != nil {
		t.Fatalf("decision row: %v", err)
	}
	if decision != "APPROVED" {
		t.Errorf("decision = %q, want APPROVED", decision)
	}
	if reasonCode != "" {
		t.Errorf("reason_code = %q, want empty for approval", reasonCode)
	}
	if len(rulesHit) != 0 {
		t.Errorf("rules_hit = %v, want empty for approval", rulesHit)
	}
	if sender != f.sender || amount != 150_000 || currency != "IDR" {
		t.Errorf("sender/amount/currency = %s/%d/%s, want %s/150000/IDR", sender, amount, currency, f.sender)
	}

	var env []byte
	if err := f.pool.QueryRow(ctx, `
		SELECT payload FROM outbox WHERE subject = $1 AND aggregate_id = $2`,
		eventbus.SubjectRiskApproved, f.transfer).Scan(&env); err != nil {
		t.Fatalf("risk.approved row: %v", err)
	}
	decoded, err := eventbus.UnmarshalEnvelope(env)
	if err != nil {
		t.Fatalf("envelope: %v", err)
	}
	var approved pb.RiskApproved
	if err := proto.Unmarshal(decoded.GetPayload(), &approved); err != nil {
		t.Fatalf("payload: %v", err)
	}
	if approved.GetDecisionId() != decisionID.String() {
		t.Errorf("risk.approved decision_id = %q, want %s", approved.GetDecisionId(), decisionID)
	}
	if decoded.GetCorrelationId() != f.transfer.String() {
		t.Errorf("correlation_id = %q, want %s", decoded.GetCorrelationId(), f.transfer)
	}
	if decoded.GetCausationId() != ev.ID.String() {
		t.Errorf("causation_id = %q, want %s", decoded.GetCausationId(), ev.ID)
	}

	if got := riskDecisionCount(t, "APPROVED"); got < 1 {
		t.Errorf("payflow_risk_decisions_total{decision=APPROVED} = %v, want >= 1", got)
	}
}

func assertDecisionCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, transferID uuid.UUID, want int) {
	t.Helper()
	var got int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM risk_decisions WHERE transfer_id = $1", transferID).Scan(&got); err != nil {
		t.Fatalf("count decisions: %v", err)
	}
	if got != want {
		t.Errorf("risk_decisions = %d, want %d", got, want)
	}
}

func assertOutboxCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, subject string, transferID uuid.UUID, want int) {
	t.Helper()
	var got int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM outbox WHERE subject = $1 AND aggregate_id = $2", subject, transferID).Scan(&got); err != nil {
		t.Fatalf("count outbox %s: %v", subject, err)
	}
	if got != want {
		t.Errorf("%s outbox rows = %d, want %d", subject, got, want)
	}
}

func assertOutboxSubjectCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, subject string, want int) {
	t.Helper()
	var got int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM outbox WHERE subject = $1", subject).Scan(&got); err != nil {
		t.Fatalf("count outbox %s: %v", subject, err)
	}
	if got != want {
		t.Errorf("%s outbox rows = %d, want %d", subject, got, want)
	}
}

func riskDecisionCount(t *testing.T, decision string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() != "payflow_risk_decisions_total" {
			continue
		}
		for _, m := range family.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "decision" && l.GetValue() == decision {
					return m.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}

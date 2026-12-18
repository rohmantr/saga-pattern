package e2e_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/testdb"
)

// BND-022: a duplicated transfer.initiated yields exactly one risk decision,
// one risk.approved event and one audit record.
func TestRiskDuplicateInitiatedOneDecision(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e starts services and containers")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	riskPool, riskDSN := riskDB(t)
	natsURL := testdb.NATS(t)
	riskAddr := startRisk(t, ctx, riskDSN, natsURL, nil).addr

	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatalf("nats connect: %v", err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}

	transferID := uuid.Must(uuid.NewV7())
	senderID := uuid.Must(uuid.NewV7())
	payload := &pb.TransferInitiated{
		TransferId:      transferID.String(),
		SenderAccountId: senderID.String(),
		AmountMinor:     150_000,
		Currency:        "IDR",
	}
	// Two distinct event ids for the same transfer: dedupe is per transfer.
	publishEvent(t, ctx, js, eventbus.SubjectTransferInitiated, transferID, payload)
	publishEvent(t, ctx, js, eventbus.SubjectTransferInitiated, transferID, payload)

	waitForCount(t, ctx, riskPool, "SELECT count(*) FROM risk_decisions WHERE transfer_id = $1", 1, transferID)
	var decisions int
	if err := riskPool.QueryRow(ctx, "SELECT count(*) FROM risk_decisions WHERE transfer_id = $1", transferID).Scan(&decisions); err != nil {
		t.Fatalf("count decisions: %v", err)
	}
	if decisions != 1 {
		t.Errorf("risk_decisions = %d, want 1", decisions)
	}
	for _, subject := range []string{eventbus.SubjectRiskApproved, eventbus.SubjectAuditRecord} {
		var n int
		if err := riskPool.QueryRow(ctx, "SELECT count(*) FROM outbox WHERE subject = $1", subject).Scan(&n); err != nil {
			t.Fatalf("count %s: %v", subject, err)
		}
		if n != 1 {
			t.Errorf("%s outbox rows = %d, want 1", subject, n)
		}
	}
	if n := scrapeMetric(t, ctx, riskAddr, "payflow_risk_decisions_total"); n < 1 {
		t.Errorf("payflow_risk_decisions_total = %v, want >= 1", n)
	}
}

func waitForCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, query string, want int, args ...any) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		var got int
		if err := pool.QueryRow(ctx, query, args...).Scan(&got); err != nil {
			t.Fatalf("count: %v", err)
		}
		if got >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("count = %d, want >= %d", got, want)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

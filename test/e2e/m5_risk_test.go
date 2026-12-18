package e2e_test

// E2E risk tests pin FR-RSK-01 and FR-RSK-02, TRD v1 §4.4.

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
	"github.com/rohmantr/saga-pattern/pkg/reason"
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

// BND-022: an over-limit transfer ends FAILED(MAX_PER_TX_EXCEEDED) with no
// balance change; a transfer at the limit still completes.
func TestMaxPerTxRejectsOverLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e starts services and containers")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	ledgerPool, ledgerDSN := ledgerDB(t)
	riskPool, riskDSN := riskDB(t)
	_, transferDSN := transferDB(t)
	natsURL := testdb.NATS(t)
	senderID, receiverID, owner := seedLedger(t, ctx, ledgerPool, 20_000_000)

	startLedger(t, ctx, ledgerDSN, natsURL, nil)
	startRisk(t, ctx, riskDSN, natsURL, nil)
	transferAddr := startTransfer(t, ctx, transferDSN, natsURL, nil).addr

	overID := createTransfer(t, ctx, transferAddr, owner, senderID, receiverID, "10000001")
	detail := waitTransferDetail(t, ctx, transferAddr, owner, overID, "FAILED")
	if detail.FailureReason == nil || *detail.FailureReason != reason.MaxPerTxExceeded {
		t.Fatalf("failure_reason = %v, want %s", detail.FailureReason, reason.MaxPerTxExceeded)
	}
	wantBalance(t, ctx, ledgerPool, senderID, 20_000_000)
	wantBalance(t, ctx, ledgerPool, receiverID, 0)
	var decision, reasonCode string
	var rulesHit []string
	if err := riskPool.QueryRow(ctx, `
		SELECT decision, reason_code, rules_hit FROM risk_decisions WHERE transfer_id = $1`, overID).
		Scan(&decision, &reasonCode, &rulesHit); err != nil {
		t.Fatalf("decision row: %v", err)
	}
	if decision != "REJECTED" || reasonCode != reason.MaxPerTxExceeded || len(rulesHit) != 1 || rulesHit[0] != "MAX_PER_TX" {
		t.Errorf("decision/reason/rules_hit = %q/%q/%v, want REJECTED/%s/[MAX_PER_TX]", decision, reasonCode, rulesHit, reason.MaxPerTxExceeded)
	}

	atID := createTransfer(t, ctx, transferAddr, owner, senderID, receiverID, "10000000")
	waitTransferDetail(t, ctx, transferAddr, owner, atID, "COMPLETED")
	wantBalance(t, ctx, ledgerPool, senderID, 10_000_000)
	wantBalance(t, ctx, ledgerPool, receiverID, 10_000_000)
}

// BND-022: DAILY_LIMIT accumulates APPROVED transfers of one sender in the
// Jakarta calendar day; an approval at the budget passes and the next attempt
// fails with DAILY_LIMIT_EXCEEDED.
func TestDailyLimitAccumulatesEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e starts services and containers")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	ledgerPool, ledgerDSN := ledgerDB(t)
	riskPool, riskDSN := riskDB(t)
	_, transferDSN := transferDB(t)
	natsURL := testdb.NATS(t)
	senderID, receiverID, owner := seedLedger(t, ctx, ledgerPool, 20_000_000)

	// Lower the seed budget so the scenario stays fast; rules are re-read per decision.
	if _, err := riskPool.Exec(ctx, `UPDATE risk_rules SET params = '{"amount_minor": 3000000}' WHERE code = 'DAILY_LIMIT'`); err != nil {
		t.Fatalf("override daily limit: %v", err)
	}

	startLedger(t, ctx, ledgerDSN, natsURL, nil)
	startRisk(t, ctx, riskDSN, natsURL, nil)
	transferAddr := startTransfer(t, ctx, transferDSN, natsURL, nil).addr

	firstID := createTransfer(t, ctx, transferAddr, owner, senderID, receiverID, "2000000")
	waitTransferDetail(t, ctx, transferAddr, owner, firstID, "COMPLETED")

	atBudgetID := createTransfer(t, ctx, transferAddr, owner, senderID, receiverID, "1000000")
	waitTransferDetail(t, ctx, transferAddr, owner, atBudgetID, "COMPLETED")

	overID := createTransfer(t, ctx, transferAddr, owner, senderID, receiverID, "1000")
	detail := waitTransferDetail(t, ctx, transferAddr, owner, overID, "FAILED")
	if detail.FailureReason == nil || *detail.FailureReason != reason.DailyLimitExceeded {
		t.Fatalf("failure_reason = %v, want %s", detail.FailureReason, reason.DailyLimitExceeded)
	}

	var decision, reasonCode string
	var rulesHit []string
	if err := riskPool.QueryRow(ctx, `
		SELECT decision, reason_code, rules_hit FROM risk_decisions WHERE transfer_id = $1`, overID).
		Scan(&decision, &reasonCode, &rulesHit); err != nil {
		t.Fatalf("decision row: %v", err)
	}
	if decision != "REJECTED" || reasonCode != reason.DailyLimitExceeded || len(rulesHit) != 1 || rulesHit[0] != "DAILY_LIMIT" {
		t.Errorf("decision/reason/rules_hit = %q/%q/%v, want REJECTED/%s/[DAILY_LIMIT]", decision, reasonCode, rulesHit, reason.DailyLimitExceeded)
	}

	wantBalance(t, ctx, ledgerPool, senderID, 17_000_000)
	wantBalance(t, ctx, ledgerPool, receiverID, 3_000_000)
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

// BND-022: the eleventh transfer for one account within a minute is rejected by
// the default velocity rule; another account is unaffected.
func TestVelocityRejectsEleventhTransfer(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e starts services and containers")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	ledgerPool, ledgerDSN := ledgerDB(t)
	_, riskDSN := riskDB(t)
	_, transferDSN := transferDB(t)
	natsURL := testdb.NATS(t)
	senderID, receiverID, owner := seedLedger(t, ctx, ledgerPool, 100_000)

	startLedger(t, ctx, ledgerDSN, natsURL, nil)
	startRisk(t, ctx, riskDSN, natsURL, nil)
	transferAddr := startTransfer(t, ctx, transferDSN, natsURL, nil).addr

	for range 10 {
		id := createTransfer(t, ctx, transferAddr, owner, senderID, receiverID, "1000")
		waitTransferDetail(t, ctx, transferAddr, owner, id, "COMPLETED")
	}

	eleventh := createTransfer(t, ctx, transferAddr, owner, senderID, receiverID, "1000")
	detail := waitTransferDetail(t, ctx, transferAddr, owner, eleventh, "FAILED")
	if detail.FailureReason == nil || *detail.FailureReason != reason.VelocityExceeded {
		t.Fatalf("failure_reason = %v, want %s", detail.FailureReason, reason.VelocityExceeded)
	}

	otherSender, otherReceiver, otherOwner := seedLedger(t, ctx, ledgerPool, 100_000)
	otherID := createTransfer(t, ctx, transferAddr, otherOwner, otherSender, otherReceiver, "1000")
	waitTransferDetail(t, ctx, transferAddr, otherOwner, otherID, "COMPLETED")
}

package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/reason"
	"github.com/rohmantr/saga-pattern/pkg/testdb"
)

func TestFailureT02InsufficientFunds(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e starts services and containers")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	ledgerPool, ledgerDSN := ledgerDB(t)
	_, transferDSN := transferDB(t)
	_, riskDSN := riskDB(t)
	natsURL := testdb.NATS(t)
	senderID, receiverID, owner := seedLedger(t, ctx, ledgerPool, 1_000)

	startLedger(t, ctx, ledgerDSN, natsURL, nil)
	startRisk(t, ctx, riskDSN, natsURL, nil)
	transferAddr := startTransfer(t, ctx, transferDSN, natsURL, nil).addr

	transferID := createTransfer(t, ctx, transferAddr, owner, senderID, receiverID, "5000")
	detail := waitTransferDetail(t, ctx, transferAddr, owner, transferID, "FAILED")
	if detail.FailureReason == nil || *detail.FailureReason != reason.InsufficientFunds {
		t.Fatalf("failure_reason = %v, want %s", detail.FailureReason, reason.InsufficientFunds)
	}
	wantBalance(t, ctx, ledgerPool, senderID, 1_000)
	wantBalance(t, ctx, ledgerPool, receiverID, 0)
	var held int64
	if err := ledgerPool.QueryRow(ctx, "SELECT held_amount FROM accounts WHERE id = $1", senderID).Scan(&held); err != nil {
		t.Fatalf("held: %v", err)
	}
	if held != 0 {
		t.Errorf("held_amount = %d, want 0 after failed hold", held)
	}
	var holds int
	if err := ledgerPool.QueryRow(ctx, "SELECT count(*) FROM holds WHERE transfer_id = $1", transferID).Scan(&holds); err != nil {
		t.Fatalf("count holds: %v", err)
	}
	if holds != 0 {
		t.Errorf("holds = %d, want 0", holds)
	}
}

func TestFailureT09TimeoutWithoutRisk(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e starts services and containers")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	ledgerPool, _ := ledgerDB(t)
	transferPool, transferDSN := transferDB(t)
	natsURL := testdb.NATS(t)
	senderID, receiverID, owner := seedLedger(t, ctx, ledgerPool, 10_000)

	transferAddr := startTransfer(t, ctx, transferDSN, natsURL, map[string]string{
		"TRANSFER_DEADLINE": "2s", "TIMEOUT_SCAN_INTERVAL": "200ms",
	}).addr

	transferID := createTransfer(t, ctx, transferAddr, owner, senderID, receiverID, "5000")
	detail := waitTransferDetail(t, ctx, transferAddr, owner, transferID, "FAILED")
	if detail.FailureReason == nil || *detail.FailureReason != reason.Timeout {
		t.Fatalf("failure_reason = %v, want %s", detail.FailureReason, reason.Timeout)
	}
	var releaseRows int
	if err := transferPool.QueryRow(ctx,
		"SELECT count(*) FROM outbox WHERE subject = $1 AND aggregate_id = $2",
		eventbus.SubjectLedgerReleaseRequested, transferID).Scan(&releaseRows); err != nil {
		t.Fatalf("count release outbox: %v", err)
	}
	if releaseRows != 1 {
		t.Errorf("release.requested outbox rows = %d, want 1", releaseRows)
	}
	if n := scrapeMetric(t, ctx, transferAddr, "payflow_timeout_total"); n < 1 {
		t.Errorf("payflow_timeout_total = %v, want >= 1", n)
	}
	var history int
	if err := transferPool.QueryRow(ctx,
		"SELECT count(*) FROM transfer_status_history WHERE transfer_id = $1 AND to_status = 'FAILED'",
		transferID).Scan(&history); err != nil {
		t.Fatalf("count history: %v", err)
	}
	if history != 1 {
		t.Errorf("FAILED history rows = %d, want 1", history)
	}
	wantBalance(t, ctx, ledgerPool, senderID, 10_000)
}

func TestFailureT08RestartResumesSaga(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e starts services and containers")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	ledgerPool, ledgerDSN := ledgerDB(t)
	transferPool, transferDSN := transferDB(t)
	_, riskDSN := riskDB(t)
	natsURL := testdb.NATS(t)
	senderID, receiverID, owner := seedLedger(t, ctx, ledgerPool, 100_000)

	tp := startTransfer(t, ctx, transferDSN, natsURL, nil)
	transferAddr := tp.addr

	riskProc := startRisk(t, ctx, riskDSN, natsURL, nil)
	_ = riskProc

	transferID := createTransfer(t, ctx, transferAddr, owner, senderID, receiverID, "10000")
	waitTransferStatusDB(t, ctx, transferPool, transferID, "RISK_APPROVED")

	killProcessGroup(t, tp.cmd)

	startLedger(t, ctx, ledgerDSN, natsURL, map[string]string{"HOLD_EXPIRY_SCAN_INTERVAL": "1s"})
	tp.restart(t, ctx)

	detail := waitTransferDetail(t, ctx, transferAddr, owner, transferID, "COMPLETED")
	if detail.Status != "COMPLETED" {
		t.Fatalf("final status = %s, want COMPLETED", detail.Status)
	}
	wantBalance(t, ctx, ledgerPool, senderID, 90_000)
	wantBalance(t, ctx, ledgerPool, receiverID, 10_000)
	var holds, txns int
	if err := ledgerPool.QueryRow(ctx, "SELECT count(*) FROM holds WHERE transfer_id = $1", transferID).Scan(&holds); err != nil {
		t.Fatalf("count holds: %v", err)
	}
	if err := ledgerPool.QueryRow(ctx, "SELECT count(*) FROM ledger_transactions WHERE transfer_id = $1 AND kind = 'TRANSFER'", transferID).Scan(&txns); err != nil {
		t.Fatalf("count txns: %v", err)
	}
	if holds != 1 || txns != 1 {
		t.Errorf("holds=%d txns=%d, want exactly 1 each after restart", holds, txns)
	}
}

func TestFailureT12StaleEventIgnored(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e starts services and containers")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	ledgerPool, ledgerDSN := ledgerDB(t)
	transferPool, transferDSN := transferDB(t)
	_, riskDSN := riskDB(t)
	natsURL := testdb.NATS(t)
	senderID, receiverID, owner := seedLedger(t, ctx, ledgerPool, 1_000)

	startLedger(t, ctx, ledgerDSN, natsURL, nil)
	startRisk(t, ctx, riskDSN, natsURL, nil)
	transferAddr := startTransfer(t, ctx, transferDSN, natsURL, nil).addr

	transferID := createTransfer(t, ctx, transferAddr, owner, senderID, receiverID, "5000")
	waitTransferDetail(t, ctx, transferAddr, owner, transferID, "FAILED")

	var historyBefore, outboxBefore int
	if err := transferPool.QueryRow(ctx, "SELECT count(*) FROM transfer_status_history WHERE transfer_id = $1", transferID).Scan(&historyBefore); err != nil {
		t.Fatalf("history count: %v", err)
	}
	if err := transferPool.QueryRow(ctx, "SELECT count(*) FROM outbox WHERE aggregate_id = $1", transferID).Scan(&outboxBefore); err != nil {
		t.Fatalf("outbox count: %v", err)
	}

	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatalf("nats connect: %v", err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	evID := uuid.Must(uuid.NewV7())
	_, raw, err := eventbus.NewEnvelope(evID, "risk.approved", 1, "test", transferID, transferID, "", "", &pb.RiskApproved{
		TransferId: transferID.String(), DecisionId: uuid.NewString(),
	})
	if err != nil {
		t.Fatalf("envelope: %v", err)
	}
	if err := eventbus.PublishRaw(ctx, js, eventbus.SubjectRiskApproved, evID.String(), raw, nil); err != nil {
		t.Fatalf("publish stale: %v", err)
	}

	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
		if scrapeMetric(t, ctx, transferAddr, "payflow_stale_event_total") >= 1 {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if scrapeMetric(t, ctx, transferAddr, "payflow_stale_event_total") < 1 {
		t.Fatal("payflow_stale_event_total did not increase")
	}
	time.Sleep(500 * time.Millisecond)
	detail := waitTransferDetail(t, ctx, transferAddr, owner, transferID, "FAILED")
	if detail.Status != "FAILED" {
		t.Fatalf("status after stale event = %s, want FAILED", detail.Status)
	}
	var historyAfter int
	if err := transferPool.QueryRow(ctx, "SELECT count(*) FROM transfer_status_history WHERE transfer_id = $1", transferID).Scan(&historyAfter); err != nil {
		t.Fatalf("history after: %v", err)
	}
	if historyAfter != historyBefore {
		t.Errorf("history rows %d -> %d, want unchanged", historyBefore, historyAfter)
	}
	var outboxAfter int
	if err := transferPool.QueryRow(ctx, "SELECT count(*) FROM outbox WHERE aggregate_id = $1", transferID).Scan(&outboxAfter); err != nil {
		t.Fatalf("outbox after: %v", err)
	}
	if outboxAfter != outboxBefore {
		t.Errorf("outbox rows %d -> %d, want unchanged", outboxBefore, outboxAfter)
	}
}

type transferDetail struct {
	Status        string  `json:"status"`
	FailureReason *string `json:"failure_reason"`
}

func createTransfer(t *testing.T, ctx context.Context, addr string, owner, sender, receiver uuid.UUID, amount string) uuid.UUID {
	t.Helper()
	body := fmt.Sprintf(`{"sender_account_id":%q,"receiver_account_id":%q,"amount":%q,"currency":"IDR"}`,
		sender.String(), receiver.String(), amount)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/v1/transfers", bytes.NewBufferString(body))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", uuid.NewString())
	req.Header.Set("X-Dev-User-ID", owner.String())
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("create transfer: %v", err)
	}
	defer func() { _ = res.Body.Close() }()
	raw, _ := io.ReadAll(res.Body)
	if res.StatusCode != http.StatusAccepted {
		t.Fatalf("create status = %d (%s)", res.StatusCode, raw)
	}
	var created struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &created); err != nil {
		t.Fatalf("decode create: %v (%s)", err, raw)
	}
	id, err := uuid.Parse(created.ID)
	if err != nil {
		t.Fatalf("transfer id: %v", err)
	}
	return id
}

func waitTransferDetail(t *testing.T, ctx context.Context, addr string, owner, id uuid.UUID, want string) transferDetail {
	t.Helper()
	deadline := time.Now().Add(45 * time.Second)
	var last transferDetail
	for {
		if ctx.Err() != nil {
			t.Fatalf("wait detail: %v", ctx.Err())
		}
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/v1/transfers/"+id.String(), nil)
		req.Header.Set("X-Dev-User-ID", owner.String())
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("get transfer: %v", err)
		}
		raw, _ := io.ReadAll(res.Body)
		_ = res.Body.Close()
		if err := json.Unmarshal(raw, &last); err != nil {
			t.Fatalf("decode transfer: %v (%s)", err, raw)
		}
		if last.Status == want {
			return last
		}
		if time.Now().After(deadline) {
			t.Fatalf("status = %s, want %s", last.Status, want)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func waitTransferStatusDB(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id uuid.UUID, want string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		var status string
		if err := pool.QueryRow(ctx, "SELECT status FROM transfers WHERE id = $1", id).Scan(&status); err != nil {
			t.Fatalf("status db: %v", err)
		}
		if status == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("db status = %s, want %s", status, want)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func killProcessGroup(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	if cmd.Process == nil {
		return
	}
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	_, _ = cmd.Process.Wait()
}

func scrapeMetric(t *testing.T, ctx context.Context, addr, prefix string) float64 {
	t.Helper()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/metrics", nil)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0
	}
	defer func() { _ = res.Body.Close() }()
	raw, _ := io.ReadAll(res.Body)
	total := 0.0
	for _, line := range strings.Split(string(raw), "\n") {
		if !strings.HasPrefix(line, prefix) {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		var v float64
		if _, err := fmt.Sscanf(fields[1], "%g", &v); err == nil {
			total += v
		}
	}
	return total
}

// T-09: ledgerd starts after the timeout, so the hold deadline has passed.
func TestFailureT09TimeoutAfterHold(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e starts services and containers")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	ledgerPool, ledgerDSN := ledgerDB(t)
	transferPool, transferDSN := transferDB(t)
	natsURL := testdb.NATS(t)
	senderID, receiverID, owner := seedLedger(t, ctx, ledgerPool, 100_000)

	transferAddr := startTransfer(t, ctx, transferDSN, natsURL, map[string]string{
		"TRANSFER_DEADLINE": "2s", "TIMEOUT_SCAN_INTERVAL": "200ms",
	}).addr

	transferID := createTransfer(t, ctx, transferAddr, owner, senderID, receiverID, "10000")
	waitTransferStatusDB(t, ctx, transferPool, transferID, "FAILED")

	startLedger(t, ctx, ledgerDSN, natsURL, map[string]string{"HOLD_EXPIRY_SCAN_INTERVAL": "200ms"})

	deadline := time.Now().Add(30 * time.Second)
	for {
		var holds int
		if err := ledgerPool.QueryRow(ctx, "SELECT count(*) FROM holds WHERE transfer_id = $1 AND status = 'HELD'", transferID).Scan(&holds); err != nil {
			t.Fatalf("count holds: %v", err)
		}
		if holds == 0 {
			var tombstones int
			if err := ledgerPool.QueryRow(ctx, "SELECT count(*) FROM release_tombstones WHERE transfer_id = $1", transferID).Scan(&tombstones); err != nil {
				t.Fatalf("count tombstones: %v", err)
			}
			if tombstones == 1 {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("release tombstone was not recorded")
		}
		time.Sleep(200 * time.Millisecond)
	}
	wantBalance(t, ctx, ledgerPool, senderID, 100_000)
	var held int64
	if err := ledgerPool.QueryRow(ctx, "SELECT held_amount FROM accounts WHERE id = $1", senderID).Scan(&held); err != nil {
		t.Fatalf("held: %v", err)
	}
	if held != 0 {
		t.Errorf("held_amount = %d, want 0", held)
	}
}

// T-10: ledgerd dies after the hold, the frozen receiver fails capture, release restores.
func TestFailureT10CaptureFailsOnFrozenReceiver(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e starts services and containers")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	ledgerPool, ledgerDSN := ledgerDB(t)
	_, transferDSN := transferDB(t)
	_, riskDSN := riskDB(t)
	natsURL := testdb.NATS(t)
	senderID, receiverID, owner := seedLedger(t, ctx, ledgerPool, 10_000)

	lp := startLedger(t, ctx, ledgerDSN, natsURL, map[string]string{"HOLD_EXPIRY_SCAN_INTERVAL": "200ms"})
	startRisk(t, ctx, riskDSN, natsURL, nil)
	transferAddr := startTransfer(t, ctx, transferDSN, natsURL, map[string]string{
		"TRANSFER_DEADLINE": "60s", "TIMEOUT_SCAN_INTERVAL": "5s",
	}).addr

	transferID := createTransfer(t, ctx, transferAddr, owner, senderID, receiverID, "5000")
	waitForHeldHold(t, ctx, ledgerPool, transferID)

	killProcessGroup(t, lp.cmd)
	if _, err := ledgerPool.Exec(ctx, "UPDATE accounts SET status = 'FROZEN' WHERE id = $1", receiverID); err != nil {
		t.Fatalf("freeze receiver: %v", err)
	}
	lp.restart(t, ctx)

	detail := waitTransferDetail(t, ctx, transferAddr, owner, transferID, "FAILED")
	if detail.FailureReason == nil || *detail.FailureReason != reason.AccountNotActive {
		t.Fatalf("failure_reason = %v, want %s", detail.FailureReason, reason.AccountNotActive)
	}
	wantBalance(t, ctx, ledgerPool, senderID, 10_000)
	wantBalance(t, ctx, ledgerPool, receiverID, 0)
	waitForRelease(t, ctx, ledgerPool, senderID, transferID)
}

// waitForRelease waits until the ledger has applied release for transferID: funds
// available again, hold RELEASED, and both ledger events recorded.
func waitForRelease(t *testing.T, ctx context.Context, pool *pgxpool.Pool, senderID, transferID uuid.UUID) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var last string
	for {
		var held int64
		if err := pool.QueryRow(ctx, "SELECT held_amount FROM accounts WHERE id = $1", senderID).Scan(&held); err != nil {
			t.Fatalf("held: %v", err)
		}
		var status string
		if err := pool.QueryRow(ctx, "SELECT status FROM holds WHERE transfer_id = $1", transferID).Scan(&status); err != nil {
			t.Fatalf("hold status: %v", err)
		}
		last = ""
		if held != 0 {
			last = fmt.Sprintf("held_amount = %d, want 0 after release", held)
		} else if status != "RELEASED" {
			last = fmt.Sprintf("hold status = %s, want RELEASED", status)
		}
		for _, subject := range []string{eventbus.SubjectLedgerCaptureFailed, eventbus.SubjectLedgerFundsReleased} {
			var n int
			if err := pool.QueryRow(ctx,
				"SELECT count(*) FROM outbox WHERE subject = $1 AND aggregate_id = $2", subject, transferID).Scan(&n); err != nil {
				t.Fatalf("count %s: %v", subject, err)
			}
			if n != 1 && last == "" {
				last = fmt.Sprintf("%s rows = %d, want 1", subject, n)
			}
		}
		if last == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("release not applied: %s", last)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// T-09(ii): release lands first, so the late hold.requested hits the tombstone.
func TestFailureT09TombstoneRejectsLateHold(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e starts services and containers")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	ledgerPool, ledgerDSN := ledgerDB(t)
	natsURL := testdb.NATS(t)
	senderID, receiverID, owner := seedLedger(t, ctx, ledgerPool, 10_000)

	startLedger(t, ctx, ledgerDSN, natsURL, map[string]string{"HOLD_EXPIRY_SCAN_INTERVAL": "200ms"})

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
	publishEvent(t, ctx, js, eventbus.SubjectLedgerReleaseRequested, transferID, &pb.LedgerReleaseRequested{
		TransferId: transferID.String(), Reason: reason.Timeout,
	})
	waitForTombstone(t, ctx, ledgerPool, transferID)

	publishEvent(t, ctx, js, eventbus.SubjectLedgerHoldRequested, transferID, &pb.LedgerHoldRequested{
		TransferId:        transferID.String(),
		SenderAccountId:   senderID.String(),
		ReceiverAccountId: receiverID.String(),
		OwnerId:           owner.String(),
		AmountMinor:       5_000,
		ExpiresAt:         time.Now().UTC().Add(time.Minute).Format(time.RFC3339),
	})

	deadline := time.Now().Add(30 * time.Second)
	for {
		var n int
		if err := ledgerPool.QueryRow(ctx,
			"SELECT count(*) FROM outbox WHERE subject = $1 AND aggregate_id = $2",
			eventbus.SubjectLedgerHoldFailed, transferID).Scan(&n); err != nil {
			t.Fatalf("count hold.failed: %v", err)
		}
		if n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("hold.failed rows = %d, want 1", n)
		}
		time.Sleep(100 * time.Millisecond)
	}
	var holds int
	if err := ledgerPool.QueryRow(ctx, "SELECT count(*) FROM holds WHERE transfer_id = $1", transferID).Scan(&holds); err != nil {
		t.Fatalf("count holds: %v", err)
	}
	if holds != 0 {
		t.Errorf("holds = %d, want 0 (tombstone)", holds)
	}
	wantBalance(t, ctx, ledgerPool, senderID, 10_000)
}

func waitForHeldHold(t *testing.T, ctx context.Context, pool *pgxpool.Pool, transferID uuid.UUID) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		var n int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM holds WHERE transfer_id = $1 AND status = 'HELD'", transferID).Scan(&n); err != nil {
			t.Fatalf("count holds: %v", err)
		}
		if n == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("holds HELD = %d, want 1", n)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func waitForTombstone(t *testing.T, ctx context.Context, pool *pgxpool.Pool, transferID uuid.UUID) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		var n int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM release_tombstones WHERE transfer_id = $1", transferID).Scan(&n); err != nil {
			t.Fatalf("count tombstones: %v", err)
		}
		if n == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("tombstones = %d, want 1", n)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func publishEvent(t *testing.T, ctx context.Context, js jetstream.JetStream, subject string, transferID uuid.UUID, msg proto.Message) {
	t.Helper()
	evID := uuid.Must(uuid.NewV7())
	_, raw, err := eventbus.NewEnvelope(evID, subject, 1, "test", transferID, transferID, "", "", msg)
	if err != nil {
		t.Fatalf("envelope %s: %v", subject, err)
	}
	if err := eventbus.PublishRaw(ctx, js, subject, evID.String(), raw, nil); err != nil {
		t.Fatalf("publish %s: %v", subject, err)
	}
}

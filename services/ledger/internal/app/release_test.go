package app_test

import (
	"context"
	"sync"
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
	"github.com/rohmantr/saga-pattern/services/ledger/internal/adapter/postgres"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/app"
	"github.com/rohmantr/saga-pattern/services/ledger/migrations"
)

type ledgerFixture struct {
	ctx      context.Context
	pool     *pgxpool.Pool
	store    *postgres.Store
	svc      *app.Service
	handler  idempotency.Handler[app.Tx]
	sender   uuid.UUID
	receiver uuid.UUID
	owner    uuid.UUID
}

func newLedgerFixture(t *testing.T) ledgerFixture {
	t.Helper()
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	store := postgres.New(pool)
	svc := app.New(store, time.Minute)
	sender, err := svc.CreateAccount(ctx, uuid.Must(uuid.NewV7()))
	if err != nil {
		t.Fatalf("create sender: %v", err)
	}
	receiver, err := svc.CreateAccount(ctx, uuid.Must(uuid.NewV7()))
	if err != nil {
		t.Fatalf("create receiver: %v", err)
	}
	if _, err := svc.TopUp(ctx, uuid.Must(uuid.NewV7()), sender.ID, 100_000); err != nil {
		t.Fatalf("top-up: %v", err)
	}
	return ledgerFixture{
		ctx: ctx, pool: pool, store: store, svc: svc, handler: svc.EventHandler(),
		sender: sender.ID, receiver: receiver.ID, owner: sender.OwnerID,
	}
}

func (f ledgerFixture) holdEvent(t *testing.T, transferID uuid.UUID, expiresAt time.Time) idempotency.Event {
	t.Helper()
	raw, err := proto.Marshal(&pb.LedgerHoldRequested{
		TransferId:        transferID.String(),
		SenderAccountId:   f.sender.String(),
		ReceiverAccountId: f.receiver.String(),
		AmountMinor:       10_000,
		OwnerId:           f.owner.String(),
		ExpiresAt:         expiresAt.UTC().Format(time.RFC3339),
	})
	if err != nil {
		t.Fatalf("marshal hold: %v", err)
	}
	return idempotency.Event{
		ID: uuid.Must(uuid.NewV7()), Type: "ledger.hold.requested", Producer: "transfer-service",
		Subject: eventbus.SubjectLedgerHoldRequested, Payload: raw, ReceivedAt: time.Now(),
	}
}

func (f ledgerFixture) releaseEvent(t *testing.T, transferID uuid.UUID) idempotency.Event {
	t.Helper()
	raw, err := proto.Marshal(&pb.LedgerReleaseRequested{TransferId: transferID.String(), Reason: "TIMEOUT"})
	if err != nil {
		t.Fatalf("marshal release: %v", err)
	}
	return idempotency.Event{
		ID: uuid.Must(uuid.NewV7()), Type: "ledger.release.requested", Producer: "transfer-service",
		Subject: eventbus.SubjectLedgerReleaseRequested, Payload: raw, ReceivedAt: time.Now(),
	}
}

func (f ledgerFixture) captureEvent(t *testing.T, transferID uuid.UUID) idempotency.Event {
	t.Helper()
	raw, err := proto.Marshal(&pb.LedgerCaptureRequested{
		TransferId: transferID.String(), ReceiverAccountId: f.receiver.String(),
	})
	if err != nil {
		t.Fatalf("marshal capture: %v", err)
	}
	return idempotency.Event{
		ID: uuid.Must(uuid.NewV7()), Type: "ledger.capture.requested", Producer: "transfer-service",
		Subject: eventbus.SubjectLedgerCaptureRequested, Payload: raw, ReceivedAt: time.Now(),
	}
}

func (f ledgerFixture) run(t *testing.T, ev idempotency.Event) idempotency.Result {
	t.Helper()
	res := idempotency.Run(f.ctx, f.store, "ledger-saga", ev, f.handler)
	if res.Err != nil || res.Poison {
		t.Fatalf("handler %s: %+v", ev.Type, res)
	}
	return res
}

func counterValue(t *testing.T, name, labelName, labelValue string) int64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, m := range family.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == labelName && l.GetValue() == labelValue {
					return int64(m.GetCounter().GetValue())
				}
			}
		}
	}
	return 0
}

// sampleValue reads a counter with no labels.
func sampleValue(t *testing.T, name string) int64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() != name || len(family.GetMetric()) == 0 {
			continue
		}
		return int64(family.GetMetric()[0].GetCounter().GetValue())
	}
	return 0
}

func (f ledgerFixture) countHolds(t *testing.T, transferID uuid.UUID) int {
	t.Helper()
	var n int
	if err := f.pool.QueryRow(f.ctx, "SELECT count(*) FROM holds WHERE transfer_id = $1", transferID).Scan(&n); err != nil {
		t.Fatalf("count holds: %v", err)
	}
	return n
}

func (f ledgerFixture) outboxCount(t *testing.T, subject string) int {
	t.Helper()
	var n int
	if err := f.pool.QueryRow(f.ctx, "SELECT count(*) FROM outbox WHERE subject = $1", subject).Scan(&n); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	return n
}

func (f ledgerFixture) heldAmount(t *testing.T, accountID uuid.UUID) int64 {
	t.Helper()
	var held int64
	if err := f.pool.QueryRow(f.ctx, "SELECT held_amount FROM accounts WHERE id = $1", accountID).Scan(&held); err != nil {
		t.Fatalf("held: %v", err)
	}
	return held
}

// TRD v1 10.3.
func TestReleaseIdempotentAndRestoresFunds(t *testing.T) {
	f := newLedgerFixture(t)
	transferID := uuid.Must(uuid.NewV7())
	f.run(t, f.holdEvent(t, transferID, time.Now().Add(time.Minute)))
	if got := f.heldAmount(t, f.sender); got != 10_000 {
		t.Fatalf("held after hold = %d, want 10000", got)
	}

	f.run(t, f.releaseEvent(t, transferID))
	f.run(t, f.releaseEvent(t, transferID))

	if got := f.heldAmount(t, f.sender); got != 0 {
		t.Errorf("held after release = %d, want 0", got)
	}
	if n := f.outboxCount(t, eventbus.SubjectLedgerFundsReleased); n != 1 {
		t.Errorf("funds.released rows = %d, want 1", n)
	}
}

// ADR-012.
func TestTombstoneRejectsLateHold(t *testing.T) {
	f := newLedgerFixture(t)
	transferID := uuid.Must(uuid.NewV7())

	f.run(t, f.releaseEvent(t, transferID))
	if n := f.outboxCount(t, eventbus.SubjectLedgerFundsReleased); n != 0 {
		t.Fatalf("funds.released rows = %d, want 0 (no hold existed)", n)
	}
	res := f.run(t, f.holdEvent(t, transferID, time.Now().Add(time.Minute)))
	if !res.Business {
		t.Errorf("late hold outcome = business %v, want business failure", res.Business)
	}
	if n := f.countHolds(t, transferID); n != 0 {
		t.Errorf("holds = %d, want 0 (tombstoned)", n)
	}
	if n := f.outboxCount(t, eventbus.SubjectLedgerHoldFailed); n != 1 {
		t.Errorf("hold.failed rows = %d, want 1", n)
	}
}

// TRD v1 12.3.
func TestCaptureAfterExpiryRejected(t *testing.T) {
	f := newLedgerFixture(t)
	transferID := uuid.Must(uuid.NewV7())
	f.run(t, f.holdEvent(t, transferID, time.Now().Add(time.Minute)))
	if _, err := f.pool.Exec(f.ctx,
		"UPDATE holds SET expires_at = now() - interval '1 second' WHERE transfer_id = $1", transferID); err != nil {
		t.Fatalf("expire hold: %v", err)
	}

	res := f.run(t, f.captureEvent(t, transferID))
	if !res.Business {
		t.Errorf("late capture outcome business = %v, want true", res.Business)
	}
	if n := f.outboxCount(t, eventbus.SubjectLedgerCaptureFailed); n != 1 {
		t.Errorf("capture.failed rows = %d, want 1", n)
	}
	if got := f.heldAmount(t, f.sender); got != 10_000 {
		t.Errorf("held after rejected capture = %d, want 10000", got)
	}
}

// ADR-012.
func TestHoldWithExpiredDeadlineFailsWithoutHold(t *testing.T) {
	f := newLedgerFixture(t)
	transferID := uuid.Must(uuid.NewV7())
	res := f.run(t, f.holdEvent(t, transferID, time.Now().Add(-time.Second)))
	if !res.Business {
		t.Errorf("expired hold outcome business = %v, want true", res.Business)
	}
	if n := f.countHolds(t, transferID); n != 0 {
		t.Errorf("holds = %d, want 0", n)
	}
	if got := f.heldAmount(t, f.sender); got != 0 {
		t.Errorf("held = %d, want 0", got)
	}
}

// T-10.
func TestCaptureAfterReceiverFrozenReleasesNothing(t *testing.T) {
	f := newLedgerFixture(t)
	transferID := uuid.Must(uuid.NewV7())
	f.run(t, f.holdEvent(t, transferID, time.Now().Add(time.Minute)))
	if _, err := f.pool.Exec(f.ctx,
		"UPDATE accounts SET status = 'FROZEN' WHERE id = $1", f.receiver); err != nil {
		t.Fatalf("freeze receiver: %v", err)
	}
	res := f.run(t, f.captureEvent(t, transferID))
	if !res.Business {
		t.Errorf("capture on frozen receiver business = %v, want true", res.Business)
	}
	f.run(t, f.releaseEvent(t, transferID))
	if got := f.heldAmount(t, f.sender); got != 0 {
		t.Errorf("held after release = %d, want 0 (T-10)", got)
	}
}

// TRD v1 10.4.
func TestHoldExpiryWorkerReleases(t *testing.T) {
	f := newLedgerFixture(t)
	transferID := uuid.Must(uuid.NewV7())
	if _, err := f.svc.Hold(f.ctx, app.HoldInput{
		TransferID: transferID, SenderID: f.sender, ReceiverID: f.receiver,
		OwnerID: f.owner, Amount: 10_000, ExpiresAt: time.Now().Add(-time.Second),
	}); err != nil {
		t.Fatalf("hold: %v", err)
	}
	n, err := f.svc.RunHoldExpiryOnce(f.ctx, 10)
	if err != nil {
		t.Fatalf("expiry sweep: %v", err)
	}
	if n == 0 {
		t.Fatalf("expired holds released = 0, want >= 1")
	}
	if got := f.heldAmount(t, f.sender); got != 0 {
		t.Errorf("held after expiry = %d, want 0", got)
	}
	if got := f.outboxCount(t, eventbus.SubjectLedgerFundsReleased); got != 1 {
		t.Errorf("funds.released rows = %d, want 1", got)
	}
	var tombstones int
	if err := f.pool.QueryRow(f.ctx, "SELECT count(*) FROM release_tombstones WHERE transfer_id = $1", transferID).Scan(&tombstones); err != nil {
		t.Fatalf("count tombstones: %v", err)
	}
	if tombstones != 1 {
		t.Errorf("release tombstones = %d, want 1", tombstones)
	}
	var status string
	if err := f.pool.QueryRow(f.ctx, "SELECT status FROM holds WHERE transfer_id = $1", transferID).Scan(&status); err != nil {
		t.Fatalf("hold status: %v", err)
	}
	if status != "RELEASED" {
		t.Errorf("hold status = %s, want RELEASED", status)
	}
}

// TRD v1 12.3: release on a CAPTURED hold counts as a stale event.
func TestReleaseAfterCaptureIsNoopAndCountsStale(t *testing.T) {
	f := newLedgerFixture(t)
	transferID := uuid.Must(uuid.NewV7())
	f.run(t, f.holdEvent(t, transferID, time.Now().Add(time.Minute)))
	f.run(t, f.captureEvent(t, transferID))
	before := counterValue(t, "payflow_stale_event_total", "consumer", "ledger-saga")

	f.run(t, f.releaseEvent(t, transferID))

	if n := f.outboxCount(t, eventbus.SubjectLedgerFundsReleased); n != 0 {
		t.Errorf("funds.released rows = %d, want 0 after capture", n)
	}
	if after := counterValue(t, "payflow_stale_event_total", "consumer", "ledger-saga"); after != before+1 {
		t.Errorf("stale events %v -> %v, want +1", before, after)
	}
}

// ADR-012.
func TestHoldWithoutExpiresAtUsesTTL(t *testing.T) {
	f := newLedgerFixture(t)
	transferID := uuid.Must(uuid.NewV7())
	raw, err := proto.Marshal(&pb.LedgerHoldRequested{
		TransferId:        transferID.String(),
		SenderAccountId:   f.sender.String(),
		ReceiverAccountId: f.receiver.String(),
		AmountMinor:       10_000,
		OwnerId:           f.owner.String(),
	})
	if err != nil {
		t.Fatalf("marshal hold: %v", err)
	}
	ev := idempotency.Event{
		ID: uuid.Must(uuid.NewV7()), Type: "ledger.hold.requested", Producer: "transfer-service",
		Subject: eventbus.SubjectLedgerHoldRequested, Payload: raw, ReceivedAt: time.Now(),
	}
	if res := f.run(t, ev); !res.Business && f.countHolds(t, transferID) != 1 {
		t.Fatalf("holds = %d, want 1 with TTL fallback", f.countHolds(t, transferID))
	}
	var expiresAt time.Time
	if err := f.pool.QueryRow(f.ctx, "SELECT expires_at FROM holds WHERE transfer_id = $1", transferID).Scan(&expiresAt); err != nil {
		t.Fatalf("expires_at: %v", err)
	}
	if !expiresAt.After(time.Now()) {
		t.Errorf("expires_at = %s, want in the future (TTL fallback)", expiresAt)
	}
}

// ADR-012.
func TestHoldWithMalformedExpiresAtFails(t *testing.T) {
	f := newLedgerFixture(t)
	transferID := uuid.Must(uuid.NewV7())
	raw, err := proto.Marshal(&pb.LedgerHoldRequested{
		TransferId:        transferID.String(),
		SenderAccountId:   f.sender.String(),
		ReceiverAccountId: f.receiver.String(),
		AmountMinor:       10_000,
		OwnerId:           f.owner.String(),
		ExpiresAt:         "31-12-2026",
	})
	if err != nil {
		t.Fatalf("marshal hold: %v", err)
	}
	ev := idempotency.Event{
		ID: uuid.Must(uuid.NewV7()), Type: "ledger.hold.requested", Producer: "transfer-service",
		Subject: eventbus.SubjectLedgerHoldRequested, Payload: raw, ReceivedAt: time.Now(),
	}
	if res := f.run(t, ev); !res.Business {
		t.Errorf("malformed expires_at outcome business = %v, want true", res.Business)
	}
	if n := f.countHolds(t, transferID); n != 0 {
		t.Errorf("holds = %d, want 0", n)
	}
	if n := f.outboxCount(t, eventbus.SubjectLedgerHoldFailed); n != 1 {
		t.Errorf("hold.failed rows = %d, want 1", n)
	}
}

// TRD v1 10.4.
func TestHoldExpiryWorkerKeepsHeldInvariant(t *testing.T) {
	f := newLedgerFixture(t)
	for range 3 {
		if _, err := f.svc.Hold(f.ctx, app.HoldInput{
			TransferID: uuid.Must(uuid.NewV7()), SenderID: f.sender, ReceiverID: f.receiver,
			OwnerID: f.owner, Amount: 10_000, ExpiresAt: time.Now().Add(-time.Second),
		}); err != nil {
			t.Fatalf("hold: %v", err)
		}
	}
	if got := f.heldAmount(t, f.sender); got != 30_000 {
		t.Fatalf("held before sweep = %d, want 30000", got)
	}
	before := sampleValue(t, "payflow_hold_expired_total")

	n, err := f.svc.RunHoldExpiryOnce(f.ctx, 10)
	if err != nil {
		t.Fatalf("expiry sweep: %v", err)
	}
	if n != 3 {
		t.Errorf("released = %d, want 3", n)
	}
	var heldSum int64
	if err := f.pool.QueryRow(f.ctx, "SELECT COALESCE(sum(hold_amount + fee_amount), 0) FROM holds WHERE status = 'HELD'").Scan(&heldSum); err != nil {
		t.Fatalf("sum holdings: %v", err)
	}
	if got := f.heldAmount(t, f.sender); got != heldSum {
		t.Errorf("held_amount = %d, want %d (sum of HELD holds)", got, heldSum)
	}
	if after := sampleValue(t, "payflow_hold_expired_total"); after != before+3 {
		t.Errorf("hold_expired_total %v -> %v, want +3", before, after)
	}
}

// TRD v1 10.4.
func TestConcurrentHoldExpiryWorkersReleaseOnce(t *testing.T) {
	f := newLedgerFixture(t)
	transferID := uuid.Must(uuid.NewV7())
	if _, err := f.svc.Hold(f.ctx, app.HoldInput{
		TransferID: transferID, SenderID: f.sender, ReceiverID: f.receiver,
		OwnerID: f.owner, Amount: 10_000, ExpiresAt: time.Now().Add(-time.Second),
	}); err != nil {
		t.Fatalf("hold: %v", err)
	}

	var wg sync.WaitGroup
	results := make([]int, 2)
	errs := make([]error, 2)
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = f.svc.RunHoldExpiryOnce(f.ctx, 10)
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("worker %d: %v", i, err)
		}
	}
	if total := results[0] + results[1]; total != 1 {
		t.Fatalf("released = %d (workers %v), want 1", total, results)
	}
	if got := f.outboxCount(t, eventbus.SubjectLedgerFundsReleased); got != 1 {
		t.Errorf("funds.released rows = %d, want 1", got)
	}
	if got := f.heldAmount(t, f.sender); got != 0 {
		t.Errorf("held = %d, want 0", got)
	}
}

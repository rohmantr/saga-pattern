package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/pkg/testdb"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/adapter/postgres"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/app"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/domain"
	"github.com/rohmantr/saga-pattern/services/ledger/migrations"
)

// BND-026: with clean data every check reports zero mismatches.
func TestReconciliationCleanDataReportsNoMismatch(t *testing.T) {
	h := newReconHarness(t)
	sender, receiver := h.accounts(t, 10_000)
	h.settle(t, sender.ID, receiver.ID, 2_500, "COMPLETED", time.Now().Add(time.Hour))

	before := mismatchCount(t, app.CheckAccountBalance)
	res := h.run(t, false)
	if got := mismatchCount(t, app.CheckAccountBalance); got != before {
		t.Errorf("mismatch counter moved on clean data: %v -> %v", before, got)
	}
	for _, check := range app.InvariantChecks {
		if got := res.Checks[check]; got != 0 {
			t.Errorf("%s = %d, want 0 on clean data", check, got)
		}
	}
	if got := res.Checks[app.CheckDanglingTransfer]; got != 0 {
		t.Errorf("dangling_transfer = %d, want 0", got)
	}
	if n := h.countRuns(t); n != 1 {
		t.Errorf("reconciliation_runs = %d, want 1", n)
	}
}

// BND-026: each injected damage must light the check that names it.
func TestReconciliationDetectsInjectedDamage(t *testing.T) {
	tests := []struct {
		name  string
		check string
		apply func(t *testing.T, h *reconHarness)
	}{
		{
			name:  "balance forced out of step with entries",
			check: app.CheckAccountBalance,
			apply: func(t *testing.T, h *reconHarness) {
				sender, _ := h.accounts(t, 1_000)
				h.execLedger(t, "UPDATE accounts SET balance = balance + 1 WHERE id = $1", sender.ID)
			},
		},
		{
			name:  "orphan HELD hold not reflected in held_amount",
			check: app.CheckHoldSum,
			apply: func(t *testing.T, h *reconHarness) {
				sender, receiver := h.accounts(t, 1_000)
				h.insertHold(t, sender.ID, receiver.ID, 400)
			},
		},
		{
			name:  "COMPLETED transfer without ledger transaction",
			check: app.CheckCompletedWithoutTx,
			apply: func(t *testing.T, h *reconHarness) {
				h.insertTransfer(t, "COMPLETED", time.Now().Add(time.Hour))
			},
		},
		{
			name:  "FAILED transfer with ledger transaction",
			check: app.CheckFailedWithTx,
			apply: func(t *testing.T, h *reconHarness) {
				sender, receiver := h.accounts(t, 1_000)
				h.settle(t, sender.ID, receiver.ID, 100, "FAILED", time.Now().Add(time.Hour))
			},
		},
		{
			name:  "non-final transfer past deadline plus tolerance",
			check: app.CheckDanglingTransfer,
			apply: func(t *testing.T, h *reconHarness) {
				h.insertTransfer(t, "PENDING", time.Now().Add(-3*time.Minute))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newReconHarness(t)
			tt.apply(t, h)

			before := mismatchCount(t, tt.check)
			res := h.run(t, false)
			if got := res.Checks[tt.check]; got == 0 {
				t.Errorf("%s = 0, want mismatch for %q", tt.check, tt.name)
			}
			if _, ok := res.Checks[tt.check]; !ok {
				t.Errorf("%s missing from result", tt.check)
			}
			if got := mismatchCount(t, tt.check); got <= before {
				t.Errorf("mismatch counter for %s did not increase: %v -> %v", tt.check, before, got)
			}
		})
	}
}

// BND-026: the full run prunes runs older than 30 days; incremental does not.
func TestReconciliationFullRunPrunesOldRuns(t *testing.T) {
	h := newReconHarness(t)
	h.execLedger(t, `INSERT INTO reconciliation_runs (id, started_at, finished_at, mode, checks)
		VALUES ($1, now() - interval '31 days', now() - interval '31 days', 'incremental', '{}')`, uuid.Must(uuid.NewV7()))

	h.run(t, false)
	if n := h.countRuns(t); n != 2 {
		t.Fatalf("runs after incremental = %d, want 2 (old run kept)", n)
	}
	h.run(t, true)
	if n := h.countRuns(t); n != 2 {
		t.Errorf("runs after full = %d, want 2 (incremental + full kept, old pruned)", n)
	}
	var kept int
	if err := h.ledger.QueryRow(context.Background(), "SELECT count(*) FROM reconciliation_runs WHERE started_at < now() - interval '30 days'").Scan(&kept); err != nil {
		t.Fatalf("count old: %v", err)
	}
	if kept != 0 {
		t.Errorf("old runs remaining = %d, want 0", kept)
	}
}

type reconHarness struct {
	ledger   *pgxpool.Pool
	transfer *pgxpool.Pool
	svc      *app.Service
	rec      *app.Reconciler
}

func newReconHarness(t *testing.T) *reconHarness {
	t.Helper()
	ledger := testdb.Pool(t, migrations.Up)
	transfer, _ := testdb.Schema(t)
	ctx := context.Background()
	if _, err := transfer.Exec(ctx, `CREATE TABLE transfers (
		id UUID PRIMARY KEY,
		status TEXT NOT NULL,
		deadline_at TIMESTAMPTZ NOT NULL)`); err != nil {
		t.Fatalf("create transfers: %v", err)
	}
	return &reconHarness{
		ledger:   ledger,
		transfer: transfer,
		svc:      app.New(postgres.New(ledger), time.Minute),
		rec:      app.NewReconciler(postgres.New(ledger), postgres.NewTransferReader(transfer)),
	}
}

// accounts creates a funded sender and an empty receiver wallet.
func (h *reconHarness) accounts(t *testing.T, topUpAmount int64) (domain.Account, domain.Account) {
	t.Helper()
	sender := mustCreateAccount(t, h.svc)
	receiver := mustCreateAccount(t, h.svc)
	topUp(t, h.svc, sender.ID, money.Amount(topUpAmount))
	return sender, receiver
}

// settle moves funds through hold+capture and records the transfer status in the
// transfer database, the shape the saga leaves behind.
func (h *reconHarness) settle(t *testing.T, senderID, receiverID uuid.UUID, amount int64, status string, deadline time.Time) uuid.UUID {
	t.Helper()
	ctx := context.Background()
	transferID := newID(t)
	if _, err := h.svc.Hold(ctx, app.HoldInput{
		TransferID: transferID, SenderID: senderID, ReceiverID: receiverID, Amount: money.Amount(amount),
	}); err != nil {
		t.Fatalf("hold: %v", err)
	}
	if _, err := h.svc.Capture(ctx, transferID, receiverID); err != nil {
		t.Fatalf("capture: %v", err)
	}
	h.insertTransferWithID(t, transferID, status, deadline)
	return transferID
}

func (h *reconHarness) insertTransfer(t *testing.T, status string, deadline time.Time) uuid.UUID {
	t.Helper()
	id := newID(t)
	h.insertTransferWithID(t, id, status, deadline)
	return id
}

func (h *reconHarness) insertTransferWithID(t *testing.T, id uuid.UUID, status string, deadline time.Time) {
	t.Helper()
	if _, err := h.transfer.Exec(context.Background(),
		"INSERT INTO transfers (id, status, deadline_at) VALUES ($1, $2, $3)", id, status, deadline); err != nil {
		t.Fatalf("insert transfer: %v", err)
	}
}

func (h *reconHarness) insertHold(t *testing.T, accountID, transferID uuid.UUID, amount int64) {
	t.Helper()
	if _, err := h.ledger.Exec(context.Background(), `INSERT INTO holds
		(id, transfer_id, account_id, hold_amount, status, expires_at)
		VALUES ($1, $2, $3, $4, 'HELD', now() + interval '1 hour')`,
		uuid.Must(uuid.NewV7()), transferID, accountID, amount); err != nil {
		t.Fatalf("insert hold: %v", err)
	}
}

func (h *reconHarness) run(t *testing.T, full bool) app.ReconResult {
	t.Helper()
	res, err := h.rec.Run(context.Background(), full)
	if err != nil {
		t.Fatalf("reconciliation run: %v", err)
	}
	return res
}

func (h *reconHarness) countRuns(t *testing.T) int {
	t.Helper()
	var n int
	if err := h.ledger.QueryRow(context.Background(), "SELECT count(*) FROM reconciliation_runs").Scan(&n); err != nil {
		t.Fatalf("count runs: %v", err)
	}
	return n
}

func (h *reconHarness) execLedger(t *testing.T, sql string, args ...any) {
	t.Helper()
	if _, err := h.ledger.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("exec: %v", err)
	}
}

// mismatchCount reads payflow_reconciliation_mismatch_total{check} from the
// default registry; 0 when the series has not been created yet.
func mismatchCount(t *testing.T, check string) uint64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() != "payflow_reconciliation_mismatch_total" {
			continue
		}
		for _, m := range family.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "check" && l.GetValue() == check {
					return uint64(m.GetCounter().GetValue())
				}
			}
		}
	}
	return 0
}

package app

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"

	"github.com/rohmantr/saga-pattern/pkg/metrics"
)

// Stable check names (ADR-022); they are alert labels and test oracles.
const (
	CheckGlobalBalance      = "global_balance"
	CheckAccountBalance     = "account_balance"
	CheckHoldSum            = "hold_sum"
	CheckHoldBounds         = "hold_bounds"
	CheckCompletedWithoutTx = "completed_without_tx"
	CheckFailedWithTx       = "failed_with_tx"
	CheckTotalBalance       = "total_balance"
	CheckDanglingTransfer   = "dangling_transfer"
	danglingTolerance       = 2 * time.Minute
	reconciliationRetention = 30 * 24 * time.Hour
)

// InvariantChecks are the seven fund-integrity checks; dangling_transfer is
// informational and never counts as an invariant violation.
//
// total_balance is ADR-022's derived I-7: SUM(balance) = SUM(CREDIT) - SUM(DEBIT)
// over all accounts. It is a linear projection of the per-account diffs, so it
// can only fire when account_balance already fires; it stays an invariant check
// (recon exit code, invariant harness) but its page alert is suppressed in the
// rules to avoid two pages for one corruption. The literal top-up/withdraw I-7
// replaces it in M11.
var InvariantChecks = []string{
	CheckGlobalBalance,
	CheckAccountBalance,
	CheckHoldSum,
	CheckHoldBounds,
	CheckCompletedWithoutTx,
	CheckFailedWithTx,
	CheckTotalBalance,
}

// ledgerChecks are computed from the ledger database alone; the cross-DB
// checks are assembled in inspect.
var ledgerChecks = []string{
	CheckGlobalBalance,
	CheckAccountBalance,
	CheckHoldSum,
	CheckHoldBounds,
	CheckTotalBalance,
}

// ReconResult is one run's mismatch count per check.
type ReconResult struct {
	Mode   string
	Checks map[string]int64
}

// ReconStore reads the ledger invariants and persists run results.
type ReconStore interface {
	GlobalBalanceMismatches(ctx context.Context) (int64, error)
	AccountBalanceMismatches(ctx context.Context) (int64, error)
	HoldSumMismatches(ctx context.Context) (int64, error)
	HoldBoundsMismatches(ctx context.Context) (int64, error)
	TotalBalanceMismatches(ctx context.Context) (int64, error)
	CountTransferTransactions(ctx context.Context, transferIDs []uuid.UUID) (int64, error)
	SaveReconciliationRun(ctx context.Context, run ReconRun) error
	PruneReconciliationRuns(ctx context.Context, before time.Time) (int64, error)
}

// TransferReader is the read-only view of the transfer database the job is
// allowed to see (ADR-022): transfer ids and deadlines, nothing else.
type TransferReader interface {
	CompletedTransferIDs(ctx context.Context) ([]uuid.UUID, error)
	FailedTransferIDs(ctx context.Context) ([]uuid.UUID, error)
	DanglingTransferCount(ctx context.Context, cutoff time.Time) (int64, error)
}

// ReconRun is one row of reconciliation_runs.
type ReconRun struct {
	ID         uuid.UUID
	StartedAt  time.Time
	FinishedAt time.Time
	Mode       string
	Checks     map[string]int64
}

// Reconciler runs the invariant checks and records the result.
type Reconciler struct {
	ledger   ReconStore
	transfer TransferReader
	now      func() time.Time
}

func NewReconciler(ledger ReconStore, transfer TransferReader) *Reconciler {
	return &Reconciler{ledger: ledger, transfer: transfer, now: time.Now}
}

// Run performs one reconciliation. A full run also prunes runs past retention.
func (r *Reconciler) Run(ctx context.Context, full bool) (ReconResult, error) {
	ctx, span := otel.Tracer("ledger-service").Start(ctx, "reconciliation.run")
	defer span.End()
	started := r.now().UTC()
	mode := "incremental"
	if full {
		mode = "full"
	}
	checks, err := r.inspect(ctx)
	if err != nil {
		return ReconResult{}, err
	}
	id, err := uuid.NewV7()
	if err != nil {
		return ReconResult{}, err
	}
	finished := r.now().UTC()
	if err := r.ledger.SaveReconciliationRun(ctx, ReconRun{
		ID: id, StartedAt: started, FinishedAt: finished, Mode: mode, Checks: checks,
	}); err != nil {
		return ReconResult{}, err
	}
	if full {
		if _, err := r.ledger.PruneReconciliationRuns(ctx, finished.Add(-reconciliationRetention)); err != nil {
			return ReconResult{}, err
		}
	}
	for check, n := range checks {
		for range n {
			metrics.IncReconciliationMismatch(check)
		}
	}
	return ReconResult{Mode: mode, Checks: checks}, nil
}

func (r *Reconciler) inspect(ctx context.Context) (map[string]int64, error) {
	checks := make(map[string]int64, len(InvariantChecks)+1)
	for _, check := range ledgerChecks {
		n, err := r.invariant(ctx, check)
		if err != nil {
			return nil, fmt.Errorf("reconciliation %s: %w", check, err)
		}
		checks[check] = n
	}

	completed, err := r.transfer.CompletedTransferIDs(ctx)
	if err != nil {
		return nil, err
	}
	withTx, err := r.ledger.CountTransferTransactions(ctx, completed)
	if err != nil {
		return nil, err
	}
	checks[CheckCompletedWithoutTx] = int64(len(completed)) - withTx

	failed, err := r.transfer.FailedTransferIDs(ctx)
	if err != nil {
		return nil, err
	}
	failedWithTx, err := r.ledger.CountTransferTransactions(ctx, failed)
	if err != nil {
		return nil, err
	}
	checks[CheckFailedWithTx] = failedWithTx

	dangling, err := r.transfer.DanglingTransferCount(ctx, r.now().UTC().Add(-danglingTolerance))
	if err != nil {
		return nil, err
	}
	checks[CheckDanglingTransfer] = dangling
	return checks, nil
}

func (r *Reconciler) invariant(ctx context.Context, check string) (int64, error) {
	switch check {
	case CheckGlobalBalance:
		return r.ledger.GlobalBalanceMismatches(ctx)
	case CheckAccountBalance:
		return r.ledger.AccountBalanceMismatches(ctx)
	case CheckHoldSum:
		return r.ledger.HoldSumMismatches(ctx)
	case CheckHoldBounds:
		return r.ledger.HoldBoundsMismatches(ctx)
	case CheckTotalBalance:
		return r.ledger.TotalBalanceMismatches(ctx)
	default:
		return 0, fmt.Errorf("unknown check %q", check)
	}
}

// RunReconciliation runs the incremental job every interval and a full run
// daily at fullHour:fullMinute in loc (Asia/Jakarta per ADR-022).
func RunReconciliation(ctx context.Context, rec *Reconciler, interval time.Duration, fullHour, fullMinute int, loc *time.Location, log *slog.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	// One resettable timer, not a fresh time.After per loop: an abandoned
	// time.After is never stopped and a tick can race the full-run hour.
	full := time.NewTimer(untilNext(fullHour, fullMinute, loc, time.Now))
	defer full.Stop()
	reconciliationLoop(ctx, rec, ticker.C, full, func() time.Duration {
		return untilNext(fullHour, fullMinute, loc, time.Now)
	}, log)
}

// reconciliationLoop is the select loop; full is reset after each full run so
// it fires once per day.
func reconciliationLoop(ctx context.Context, rec *Reconciler, incremental <-chan time.Time, full *time.Timer, nextFull func() time.Duration, log *slog.Logger) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-incremental:
			runAndLog(ctx, rec, false, log)
		case <-full.C:
			runAndLog(ctx, rec, true, log)
			full.Reset(nextFull())
		}
	}
}

func runAndLog(ctx context.Context, rec *Reconciler, full bool, log *slog.Logger) {
	res, err := rec.Run(ctx, full)
	if err != nil {
		log.ErrorContext(ctx, "reconciliation run failed", "mode", res.Mode, "error", err)
		return
	}
	mismatches := 0
	for check, n := range res.Checks {
		if n > 0 && check != CheckDanglingTransfer {
			mismatches += int(n)
			log.WarnContext(ctx, "reconciliation mismatch", "check", check, "count", n)
		}
	}
	if res.Checks[CheckDanglingTransfer] > 0 {
		log.WarnContext(ctx, "dangling transfers", "count", res.Checks[CheckDanglingTransfer])
	}
	log.InfoContext(ctx, "reconciliation run complete", "mode", res.Mode, "mismatches", mismatches)
}

// untilNext returns the duration until the next fullHour:fullMinute in loc.
func untilNext(fullHour, fullMinute int, loc *time.Location, now func() time.Time) time.Duration {
	n := now().In(loc)
	next := time.Date(n.Year(), n.Month(), n.Day(), fullHour, fullMinute, 0, 0, loc)
	if !next.After(n) {
		next = next.Add(24 * time.Hour)
	}
	return next.Sub(n)
}

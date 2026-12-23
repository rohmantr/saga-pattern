package app

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

// fakeRecon records each run's mode; the cross-DB reads see nothing.
type fakeRecon struct {
	mu    sync.Mutex
	modes []string
}

func (f *fakeRecon) GlobalBalanceMismatches(context.Context) (int64, error)  { return 0, nil }
func (f *fakeRecon) AccountBalanceMismatches(context.Context) (int64, error) { return 0, nil }
func (f *fakeRecon) HoldSumMismatches(context.Context) (int64, error)        { return 0, nil }
func (f *fakeRecon) HoldBoundsMismatches(context.Context) (int64, error)     { return 0, nil }
func (f *fakeRecon) TotalBalanceMismatches(context.Context) (int64, error)   { return 0, nil }
func (f *fakeRecon) CountTransferTransactions(context.Context, []uuid.UUID) (int64, error) {
	return 0, nil
}
func (f *fakeRecon) PruneReconciliationRuns(context.Context, time.Time) (int64, error) { return 0, nil }
func (f *fakeRecon) SaveReconciliationRun(_ context.Context, run ReconRun) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.modes = append(f.modes, run.Mode)
	return nil
}

type emptyTransfer struct{}

func (emptyTransfer) CompletedTransferIDs(context.Context) ([]uuid.UUID, error) { return nil, nil }
func (emptyTransfer) FailedTransferIDs(context.Context) ([]uuid.UUID, error)    { return nil, nil }
func (emptyTransfer) DanglingTransferCount(context.Context, time.Time) (int64, error) {
	return 0, nil
}

func (f *fakeRecon) count() (incremental, full int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, m := range f.modes {
		if m == "full" {
			full++
		} else {
			incremental++
		}
	}
	return incremental, full
}

// The full run fires exactly once per day: the single timer is reset after it
// fires, so a short interval cannot steal the full run and abandoned timers
// do not leak.
func TestRunReconciliationFullRunFiresOncePerDay(t *testing.T) {
	store := &fakeRecon{}
	rec := NewReconciler(store, emptyTransfer{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		full := time.NewTimer(5 * time.Millisecond)
		defer full.Stop()
		reconciliationLoop(ctx, rec, ticker.C, full, func() time.Duration { return time.Hour }, slog.New(slog.DiscardHandler))
	}()

	deadline := time.After(2 * time.Second)
	for {
		_, full := store.count()
		if full >= 1 {
			break
		}
		select {
		case <-deadline:
			cancel()
			<-done
			t.Fatal("full run never fired")
		case <-time.After(time.Millisecond):
		}
	}
	// Give the loop a moment to (wrongly) re-fire the full timer.
	time.Sleep(50 * time.Millisecond)
	cancel()
	<-done

	incremental, full := store.count()
	if full != 1 {
		t.Errorf("full runs = %d, want exactly 1 per day", full)
	}
	if incremental == 0 {
		t.Errorf("incremental runs = 0, want the interval ticker to run")
	}
}

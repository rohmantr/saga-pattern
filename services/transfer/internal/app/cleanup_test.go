package app

import (
	"context"
	"errors"
	"testing"
	"time"
)

type fakeCleanupStore struct {
	batches []int64
	limits  []int32
	err     error
}

func (f *fakeCleanupStore) DeleteExpiredIdempotencyKeys(_ context.Context, limit int32) (int64, error) {
	f.limits = append(f.limits, limit)
	if len(f.batches) == 0 {
		return 0, f.err
	}
	n := f.batches[0]
	f.batches = f.batches[1:]
	return n, nil
}

func TestCleanupDrainsUntilPartialBatch(t *testing.T) {
	store := &fakeCleanupStore{batches: []int64{1000, 1000, 7}}
	deleted, err := NewCleanup(store).Drain(context.Background())
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	if deleted != 2007 {
		t.Errorf("deleted = %d, want 2007", deleted)
	}
	if len(store.limits) != 3 {
		t.Fatalf("statements = %d, want 3 (a full batch keeps going)", len(store.limits))
	}
	for i, limit := range store.limits {
		if limit != 1000 {
			t.Errorf("statement %d limit = %d, want 1000", i, limit)
		}
	}
}

func TestCleanupStopsOnError(t *testing.T) {
	boom := errors.New("boom")
	store := &fakeCleanupStore{batches: []int64{1000}, err: boom}
	deleted, err := NewCleanup(store).Drain(context.Background())
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
	if deleted != 1000 {
		t.Errorf("deleted = %d, want 1000 (first batch was counted)", deleted)
	}
}

func TestRunCleanupStopsWhenContextCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	calls := make(chan struct{}, 16)
	done := make(chan struct{})
	go func() {
		defer close(done)
		RunCleanup(ctx, 5*time.Millisecond, func(context.Context) { calls <- struct{}{} })
	}()

	select {
	case <-calls:
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup pass did not run")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup runner did not stop after cancel")
	}
	for len(calls) > 0 {
		<-calls
	}
	time.Sleep(20 * time.Millisecond)
	if len(calls) != 0 {
		t.Fatal("cleanup pass ran after the runner stopped")
	}
}

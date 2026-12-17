package idempotency_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/idempotency"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
)

type memStore struct {
	mu        sync.Mutex
	processed map[string]bool
	outbox    []outbox.Event
}

func newMemStore() *memStore {
	return &memStore{processed: make(map[string]bool)}
}

func (s *memStore) RunIdempotentTx(_ context.Context, fn func(idempotency.Tx) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx := &memTx{
		processed: make(map[string]bool, len(s.processed)),
	}
	for k, v := range s.processed {
		tx.processed[k] = v
	}
	if err := fn(tx); err != nil {
		return err
	}
	s.processed = tx.processed
	s.outbox = append(s.outbox, tx.outbox...)
	return nil
}

type memTx struct {
	processed map[string]bool
	outbox    []outbox.Event
}

func (t *memTx) InsertProcessedEvent(_ context.Context, consumer string, eventID uuid.UUID) (bool, error) {
	key := consumer + ":" + eventID.String()
	if t.processed[key] {
		return false, nil
	}
	t.processed[key] = true
	return true, nil
}

func (t *memTx) InsertOutbox(_ context.Context, e outbox.Event) error {
	t.outbox = append(t.outbox, e)
	return nil
}

func TestRunIdempotentAndOutcomes(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	evID := uuid.Must(uuid.NewV7())
	aggID := uuid.Must(uuid.NewV7())
	ev := idempotency.Event{ID: evID, AggregateID: aggID, Type: "test.event"}

	calls := 0
	handler := func(_ context.Context, _ idempotency.Tx, _ idempotency.Event) ([]outbox.Event, idempotency.Outcome, error) {
		calls++
		row, err := outbox.NewEvent("transfer", aggID, "payflow.test.v1", []byte("ok"), nil)
		return []outbox.Event{row}, idempotency.OutcomeOK, err
	}

	// First delivery executes and writes outbox.
	res := idempotency.Run(ctx, store, "c1", ev, handler)
	if res.Err != nil || res.Skipped || res.Poison {
		t.Fatalf("first run = %+v", res)
	}
	if calls != 1 || len(store.outbox) != 1 {
		t.Fatalf("calls=%d outbox=%d, want 1/1", calls, len(store.outbox))
	}

	// Duplicate deliveries skip without calling handler or adding outbox rows.
	for range 4 {
		dup := idempotency.Run(ctx, store, "c1", ev, handler)
		if !dup.Skipped || dup.Err != nil {
			t.Fatalf("dup run = %+v, want Skipped", dup)
		}
	}
	if calls != 1 || len(store.outbox) != 1 {
		t.Fatalf("after dups calls=%d outbox=%d, want 1/1", calls, len(store.outbox))
	}

	// Retryable error rolls back processed_events so next delivery runs again.
	evRetry := idempotency.Event{ID: uuid.Must(uuid.NewV7()), AggregateID: aggID}
	resRetry := idempotency.Run(ctx, store, "c1", evRetry, func(context.Context, idempotency.Tx, idempotency.Event) ([]outbox.Event, idempotency.Outcome, error) {
		return nil, idempotency.OutcomeRetryable, errors.New("db timeout")
	})
	if resRetry.Err == nil || resRetry.Poison || resRetry.Skipped {
		t.Fatalf("retryable = %+v", resRetry)
	}
	resAfter := idempotency.Run(ctx, store, "c1", evRetry, handler)
	if resAfter.Skipped || resAfter.Err != nil {
		t.Fatalf("after retryable = %+v, want executed", resAfter)
	}

	// Business outcome commits processed_events and failure outbox row.
	evBiz := idempotency.Event{ID: uuid.Must(uuid.NewV7()), AggregateID: aggID}
	resBiz := idempotency.Run(ctx, store, "c1", evBiz, func(context.Context, idempotency.Tx, idempotency.Event) ([]outbox.Event, idempotency.Outcome, error) {
		row, err := outbox.NewEvent("transfer", aggID, "payflow.test.failed.v1", []byte("fail"), nil)
		return []outbox.Event{row}, idempotency.OutcomeBusiness, err
	})
	if !resBiz.Business || resBiz.Err != nil {
		t.Fatalf("business = %+v", resBiz)
	}

	// Poison rolls back and flags Poison.
	evPoison := idempotency.Event{ID: uuid.Must(uuid.NewV7()), AggregateID: aggID}
	resPoison := idempotency.Run(ctx, store, "c1", evPoison, func(context.Context, idempotency.Tx, idempotency.Event) ([]outbox.Event, idempotency.Outcome, error) {
		return nil, idempotency.OutcomePoison, errors.New("bad payload")
	})
	if !resPoison.Poison || resPoison.Err == nil {
		t.Fatalf("poison = %+v", resPoison)
	}
}

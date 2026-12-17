package outbox_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/outbox"
)

type memStore struct {
	mu        sync.Mutex
	events    []outbox.Event
	published map[uuid.UUID]bool
}

func newMemStore() *memStore {
	return &memStore{published: make(map[uuid.UUID]bool)}
}

func (s *memStore) InsertOutbox(_ context.Context, e outbox.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, e)
	return nil
}

func (s *memStore) RunRelayTx(_ context.Context, fn func(outbox.RelayTx) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx := &memRelayTx{store: s, staged: make(map[uuid.UUID]bool)}
	if err := fn(tx); err != nil {
		return err
	}
	for id := range tx.staged {
		s.published[id] = true
	}
	return nil
}

type memRelayTx struct {
	store  *memStore
	staged map[uuid.UUID]bool
}

func (t *memRelayTx) ClaimUnpublished(_ context.Context, limit int) ([]outbox.Event, error) {
	var out []outbox.Event
	for _, e := range t.store.events {
		if t.store.published[e.ID] {
			continue
		}
		out = append(out, e)
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (t *memRelayTx) MarkPublished(_ context.Context, id uuid.UUID) error {
	t.staged[id] = true
	return nil
}

func TestWriterValidation(t *testing.T) {
	s := newMemStore()
	w := outbox.Writer{}
	agg := uuid.Must(uuid.NewV7())

	if err := w.Write(context.Background(), s, outbox.Event{AggregateType: "transfer", Subject: "s"}); err == nil {
		t.Fatal("expected error for nil aggregate id")
	}
	if err := w.Write(context.Background(), s, outbox.Event{AggregateID: agg, Subject: "s"}); err == nil {
		t.Fatal("expected error for empty aggregate type")
	}
	if err := w.Write(context.Background(), s, outbox.Event{AggregateType: "transfer", AggregateID: agg}); err == nil {
		t.Fatal("expected error for empty subject")
	}
	if err := w.Write(context.Background(), s, outbox.Event{AggregateType: "transfer", AggregateID: agg, Subject: "s"}); err != nil {
		t.Fatalf("valid write: %v", err)
	}
	if len(s.events) != 1 || s.events[0].ID == uuid.Nil {
		t.Fatalf("events = %+v, want 1 event with generated UUID", s.events)
	}
}

func TestRelayPartialPublishCommitsSucceeded(t *testing.T) {
	s := newMemStore()
	agg := uuid.Must(uuid.NewV7())
	e1, _ := outbox.NewEvent("transfer", agg, "s.1", []byte("1"), nil)
	e2, _ := outbox.NewEvent("transfer", agg, "s.2", []byte("2"), nil)
	_ = s.InsertOutbox(context.Background(), e1)
	_ = s.InsertOutbox(context.Background(), e2)

	calls := 0
	relay := outbox.NewRelay(s, outbox.Config{PollInterval: 10 * time.Millisecond, BatchSize: 10}, func(_ context.Context, ev outbox.Event) error {
		calls++
		if ev.ID == e2.ID {
			return errors.New("broker down")
		}
		return nil
	})

	n, err := relay.Drain(context.Background())
	if err == nil {
		t.Fatal("expected publish error on second event")
	}
	if n != 1 {
		t.Errorf("published = %d, want 1", n)
	}
	if !s.published[e1.ID] || s.published[e2.ID] {
		t.Errorf("published map = %+v, want e1 true and e2 false", s.published)
	}
	if calls != 2 {
		t.Errorf("calls = %d, want 2", calls)
	}
}

func TestRelayStartStop(t *testing.T) {
	s := newMemStore()
	agg := uuid.Must(uuid.NewV7())
	ev, _ := outbox.NewEvent("transfer", agg, "s.1", []byte("1"), nil)
	_ = s.InsertOutbox(context.Background(), ev)

	done := make(chan uuid.UUID, 1)
	relay := outbox.NewRelay(s, outbox.Config{PollInterval: 10 * time.Millisecond, BatchSize: 10}, func(_ context.Context, e outbox.Event) error {
		done <- e.ID
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	relay.Start(ctx)

	select {
	case got := <-done:
		if got != ev.ID {
			t.Errorf("got %s, want %s", got, ev.ID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for relay")
	}
	relay.Stop()
}

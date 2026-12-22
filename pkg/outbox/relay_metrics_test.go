package outbox_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/rohmantr/saga-pattern/pkg/outbox"
)

// pendingStore reports how many rows are still unpublished.
type pendingStore struct {
	*memStore
	pending int
}

func (s *pendingStore) PendingOutbox(context.Context) (int, error) { return s.pending, nil }

func TestDrainUpdatesOutboxGauges(t *testing.T) {
	s := &pendingStore{memStore: newMemStore(), pending: 4}
	agg := uuid.Must(uuid.NewV7())
	old, _ := outbox.NewEvent("transfer", agg, "s.1", []byte("1"), nil)
	old.CreatedAt = time.Now().Add(-2 * time.Second)
	_ = s.InsertOutbox(context.Background(), old)

	relay := outbox.NewRelay(s, outbox.Config{PollInterval: time.Second, BatchSize: 10, Service: "test-svc"},
		func(context.Context, outbox.Event) error { return nil })
	if _, err := relay.Drain(context.Background()); err != nil {
		t.Fatalf("drain: %v", err)
	}

	if got := gaugeValue(t, "payflow_outbox_pending", "test-svc"); got != 4 {
		t.Errorf("payflow_outbox_pending = %v, want 4", got)
	}
	if got := histogramCount(t, "payflow_outbox_publish_lag_seconds", "test-svc"); got != 1 {
		t.Errorf("payflow_outbox_publish_lag_seconds samples = %d, want 1", got)
	}
}

func gaugeValue(t *testing.T, name, service string) float64 {
	t.Helper()
	for _, family := range gatherFamilies(t) {
		if family.GetName() != name {
			continue
		}
		for _, m := range family.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "service" && l.GetValue() == service {
					return m.GetGauge().GetValue()
				}
			}
		}
	}
	return -1
}

func histogramCount(t *testing.T, name, service string) uint64 {
	t.Helper()
	for _, family := range gatherFamilies(t) {
		if family.GetName() != name {
			continue
		}
		for _, m := range family.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "service" && l.GetValue() == service {
					return m.GetHistogram().GetSampleCount()
				}
			}
		}
	}
	return 0
}

func gatherFamilies(t *testing.T) []*dto.MetricFamily {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	return families
}

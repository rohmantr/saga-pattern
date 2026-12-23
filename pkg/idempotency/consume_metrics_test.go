package idempotency_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/idempotency"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/pkg/testdb"
)

// One delivered message counts processed{result=ok}; a redelivered message
// counts redelivery plus processed{result=duplicate}.
func TestConsumeRecordsProcessedAndRedelivery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	nc, err := eventbus.Connect(ctx, testdb.NATS(t))
	if err != nil {
		t.Fatalf("nats connect: %v", err)
	}
	defer nc.Close()
	js, err := eventbus.JetStream(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	cfg := eventbus.DefaultConfig()
	cfg.AckWait = time.Second
	if err := eventbus.EnsureStreams(ctx, js, cfg); err != nil {
		t.Fatalf("ensure streams: %v", err)
	}

	consumer := "metrics-" + uuid.NewString()
	cons, err := eventbus.EnsureConsumer(ctx, js, eventbus.ConsumerConfig{
		Stream:        eventbus.StreamLedger,
		Durable:       consumer,
		FilterSubject: eventbus.SubjectLedgerReleaseRequested,
		AckWait:       cfg.AckWait,
		MaxDeliver:    2,
	})
	if err != nil {
		t.Fatalf("ensure consumer: %v", err)
	}

	evID := uuid.Must(uuid.NewV7())
	_, raw, err := eventbus.NewEnvelope(evID, "ledger.release.requested", 1, "test", uuid.Nil, uuid.Nil, "", "",
		&pb.LedgerReleaseRequested{TransferId: uuid.NewString()})
	if err != nil {
		t.Fatalf("envelope: %v", err)
	}
	if err := eventbus.PublishRaw(ctx, js, eventbus.SubjectLedgerReleaseRequested, evID.String(), raw, nil); err != nil {
		t.Fatalf("publish: %v", err)
	}

	store := newMemStore()
	calls := 0
	handler := func(_ context.Context, _ idempotency.Tx, _ idempotency.Event) ([]outbox.Event, idempotency.Outcome, error) {
		calls++
		if calls == 1 {
			return nil, idempotency.OutcomeRetryable, errors.New("transient")
		}
		return nil, idempotency.OutcomeOK, nil
	}
	cfg.BackOff = []time.Duration{50 * time.Millisecond}
	// First delivery is nak'd; the redelivery succeeds.
	for i := 0; i < 2; i++ {
		msg, err := cons.Next(jetstream.FetchMaxWait(10 * time.Second))
		if err != nil {
			t.Fatalf("fetch %d: %v", i, err)
		}
		idempotency.Consume(ctx, js, store, consumer, cfg, msg, handler)
	}

	if got := counter(t, "payflow_consumer_processed_total", map[string]string{"consumer": consumer, "result": "ok"}); got != 1 {
		t.Errorf("processed{result=ok} = %v, want 1", got)
	}
	if got := counter(t, "payflow_consumer_processed_total", map[string]string{"consumer": consumer, "result": "error"}); got != 1 {
		t.Errorf("processed{result=error} = %v, want 1", got)
	}
	if got := counter(t, "payflow_consumer_redelivery_total", map[string]string{"consumer": consumer}); got != 1 {
		t.Errorf("redelivery = %v, want 1", got)
	}
}

func counter(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
	metric:
		for _, m := range family.GetMetric() {
			got := map[string]string{}
			for _, l := range m.GetLabel() {
				got[l.GetName()] = l.GetValue()
			}
			for k, v := range labels {
				if got[k] != v {
					continue metric
				}
			}
			return m.GetCounter().GetValue()
		}
	}
	return 0
}

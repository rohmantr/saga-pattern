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

type dummyTx struct{}

func (dummyTx) InsertProcessedEvent(context.Context, string, uuid.UUID) (bool, error) {
	return true, nil
}

func (dummyTx) InsertOutbox(context.Context, outbox.Event) error { return nil }

// TRD v1 12.2: counted here, not inside pkg/eventbus.
func TestHandleMsgCountsRoutedDLQMessage(t *testing.T) {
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
	if err := eventbus.EnsureStreams(ctx, js, cfg); err != nil {
		t.Fatalf("ensure streams: %v", err)
	}

	consumer := "dlq-metric-" + uuid.NewString()
	cons, err := eventbus.EnsureConsumer(ctx, js, eventbus.ConsumerConfig{
		Stream:        eventbus.StreamLedger,
		Durable:       consumer,
		FilterSubject: eventbus.SubjectLedgerHoldRequested,
	})
	if err != nil {
		t.Fatalf("ensure consumer: %v", err)
	}
	if err := eventbus.PublishRaw(ctx, js, eventbus.SubjectLedgerHoldRequested,
		uuid.NewString(), []byte("not-an-envelope"), nil); err != nil {
		t.Fatalf("publish poison: %v", err)
	}

	msg, err := cons.Next(jetstream.FetchMaxWait(10 * time.Second))
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	res := idempotency.HandleMsg[dummyTx](ctx, js, nil, consumer, cfg, msg, nil)
	if !res.Poison {
		t.Fatalf("poison = false, want true (err %v)", res.Err)
	}
	if got := dlqCount(t, consumer); got != 1 {
		t.Fatalf("payflow_dlq_messages_total{consumer=%q} = %v, want 1", consumer, got)
	}
}

func dlqCount(t *testing.T, consumer string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() != "payflow_dlq_messages_total" {
			continue
		}
		for _, m := range family.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "consumer" && l.GetValue() == consumer {
					return m.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}

type failingStore struct{}

func (failingStore) RunIdempotentTx(context.Context, func(dummyTx) error) error {
	return errors.New("store unavailable")
}

// TRD v1 12.2.
func TestHandleMsgRoutesExhaustedMessageToDLQ(t *testing.T) {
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
	cfg.MaxDeliver = 1
	if err := eventbus.EnsureStreams(ctx, js, cfg); err != nil {
		t.Fatalf("ensure streams: %v", err)
	}

	consumer := "dlq-maxdeliver-" + uuid.NewString()
	cons, err := eventbus.EnsureConsumer(ctx, js, eventbus.ConsumerConfig{
		Stream:        eventbus.StreamLedger,
		Durable:       consumer,
		FilterSubject: eventbus.SubjectLedgerHoldRequested,
	})
	if err != nil {
		t.Fatalf("ensure consumer: %v", err)
	}

	evID := uuid.Must(uuid.NewV7())
	_, raw, err := eventbus.NewEnvelope(evID, "ledger.hold.requested", 1, "test", uuid.Nil, uuid.Nil, "", "",
		&pb.LedgerHoldRequested{TransferId: uuid.NewString()})
	if err != nil {
		t.Fatalf("envelope: %v", err)
	}
	if err := eventbus.PublishRaw(ctx, js, eventbus.SubjectLedgerHoldRequested, evID.String(), raw, nil); err != nil {
		t.Fatalf("publish: %v", err)
	}

	msg, err := cons.Next(jetstream.FetchMaxWait(10 * time.Second))
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	res := idempotency.HandleMsg[dummyTx](ctx, js, failingStore{}, consumer, cfg, msg, nil)
	if res.Err == nil || res.Poison {
		t.Fatalf("result = %+v, want retryable error routed to DLQ", res)
	}
	if got := dlqCount(t, consumer); got != 1 {
		t.Fatalf("payflow_dlq_messages_total{consumer=%q} = %v, want 1", consumer, got)
	}
}

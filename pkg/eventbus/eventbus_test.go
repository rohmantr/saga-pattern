package eventbus_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/testdb"
)

func TestConnectDegradedMode(t *testing.T) {
	nc, err := eventbus.Connect(context.Background(), "")
	if err != nil {
		t.Fatalf("degraded connect: %v", err)
	}
	if nc != nil {
		t.Fatal("expected nil conn in degraded mode")
	}
	js, err := eventbus.JetStream(nil)
	if err != nil || js != nil {
		t.Fatalf("degraded jetstream = (%v, %v), want (nil, nil)", js, err)
	}
}

func TestStreamsPublishConsumeAndHeaders(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	url := testdb.NATS(t)
	nc, err := eventbus.Connect(ctx, url)
	if err != nil {
		t.Fatalf("connect: %v", err)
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
	// Idempotent second call.
	if err := eventbus.EnsureStreams(ctx, js, cfg); err != nil {
		t.Fatalf("ensure streams second: %v", err)
	}

	cons, err := eventbus.EnsureConsumer(ctx, js, eventbus.ConsumerConfig{
		Stream:        eventbus.StreamTransfer,
		Durable:       "test-transfer-consumer",
		FilterSubject: eventbus.SubjectTransferInitiated,
		MaxDeliver:    cfg.MaxDeliver,
		AckWait:       cfg.AckWait,
		MaxAckPending: cfg.MaxAckPending,
		BackOff:       []time.Duration{50 * time.Millisecond, 100 * time.Millisecond},
	})
	if err != nil {
		t.Fatalf("ensure consumer: %v", err)
	}

	transferID := uuid.Must(uuid.NewV7())
	eventID := uuid.Must(uuid.NewV7())
	env, raw, err := eventbus.NewEnvelope(
		eventID,
		"transfer.initiated",
		1,
		"transfer-service",
		transferID,
		transferID,
		"",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		&pb.TransferInitiated{
			TransferId:  transferID.String(),
			AmountMinor: 50000,
			Currency:    "IDR",
		},
	)
	if err != nil {
		t.Fatalf("new envelope: %v", err)
	}
	headers := map[string]string{
		eventbus.HeaderTraceparent:   env.GetTraceId(),
		eventbus.HeaderCorrelationID: env.GetCorrelationId(),
	}
	// Publish twice with same eventID; JetStream deduplicates within DedupWindow.
	if err := eventbus.PublishRaw(ctx, js, eventbus.SubjectTransferInitiated, eventID.String(), raw, headers); err != nil {
		t.Fatalf("publish 1: %v", err)
	}
	if err := eventbus.PublishRaw(ctx, js, eventbus.SubjectTransferInitiated, eventID.String(), raw, headers); err != nil {
		t.Fatalf("publish 2: %v", err)
	}

	batch, err := cons.Fetch(2, jetstream.FetchMaxWait(500*time.Millisecond))
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	var msgs []jetstream.Msg
	for m := range batch.Messages() {
		msgs = append(msgs, m)
		_ = m.Ack()
	}
	if len(msgs) != 1 {
		t.Fatalf("received %d messages, want 1 (deduped by Nats-Msg-Id)", len(msgs))
	}
	if got := eventbus.HeaderValue(msgs[0], eventbus.HeaderTraceparent); got != env.GetTraceId() {
		t.Errorf("traceparent = %q, want %q", got, env.GetTraceId())
	}
	if got := eventbus.HeaderValue(msgs[0], eventbus.HeaderCorrelationID); got != transferID.String() {
		t.Errorf("correlation_id = %q, want %q", got, transferID.String())
	}
	gotEnv, err := eventbus.UnmarshalEnvelope(msgs[0].Data())
	if err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	var payload pb.TransferInitiated
	if err := proto.Unmarshal(gotEnv.GetPayload(), &payload); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if payload.GetAmountMinor() != 50000 {
		t.Errorf("amount = %d, want 50000", payload.GetAmountMinor())
	}
}

func TestLoadConfigReadsNATSCredentials(t *testing.T) {
	t.Setenv("NATS_USER", "riskd")
	t.Setenv("NATS_PASSWORD", "riskd_local")
	cfg, err := eventbus.LoadConfig()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.NATSUser != "riskd" || cfg.NATSPassword != "riskd_local" {
		t.Errorf("credentials = %q/%q", cfg.NATSUser, cfg.NATSPassword)
	}
}

func TestConnectWithCredentials(t *testing.T) {
	url := testdb.NATS(t)
	nc, err := eventbus.ConnectWithCredentials(context.Background(), url, "svc", "secret")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer nc.Close()

	// Empty credentials keep the old unauthenticated behavior.
	anon, err := eventbus.ConnectWithCredentials(context.Background(), url, "", "")
	if err != nil {
		t.Fatalf("anonymous connect: %v", err)
	}
	defer anon.Close()
}

package main

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/eventbus/pb"
	"github.com/rohmantr/saga-pattern/pkg/testdb"
)

func TestListInspectReplay(t *testing.T) {
	ctx := context.Background()
	natsURL := testdb.NATS(t)
	t.Setenv("NATS_URL", natsURL)
	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatalf("nats: %v", err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	if err := eventbus.EnsureStreams(ctx, js, eventbus.DefaultConfig()); err != nil {
		t.Fatalf("streams: %v", err)
	}

	evID := uuid.Must(uuid.NewV7())
	aggregateID := uuid.Must(uuid.NewV7())
	_, raw, err := eventbus.NewEnvelope(evID, "risk.approved", 1, "test-producer",
		aggregateID, aggregateID, "", "", &pb.RiskApproved{TransferId: aggregateID.String()})
	if err != nil {
		t.Fatalf("envelope: %v", err)
	}
	headers := map[string]string{
		"X-DLQ-Consumer":         "transfer-saga",
		"X-DLQ-Original-Subject": eventbus.SubjectRiskApproved,
		"X-DLQ-Reason":           "poison",
	}
	if err := eventbus.PublishRaw(ctx, js, "payflow.dlq.transfer-saga", evID.String(), raw, headers); err != nil {
		t.Fatalf("publish dlq: %v", err)
	}

	if err := run([]string{"list", "--consumer", "transfer-saga", "--limit", "5"}); err != nil {
		t.Fatalf("list: %v", err)
	}
	if err := run([]string{"inspect", evID.String()}); err != nil {
		t.Fatalf("inspect: %v", err)
	}
	if err := run([]string{"replay", evID.String()}); err == nil {
		t.Fatal("replay without --yes must fail")
	}
	if err := run([]string{"replay", evID.String(), "--yes"}); err != nil {
		t.Fatalf("replay: %v", err)
	}

	risk, err := js.Stream(ctx, eventbus.StreamRisk)
	if err != nil {
		t.Fatalf("risk stream: %v", err)
	}
	info, err := risk.Info(ctx)
	if err != nil {
		t.Fatalf("risk info: %v", err)
	}
	got, err := risk.GetMsg(ctx, info.State.LastSeq)
	if err != nil {
		t.Fatalf("replayed message: %v", err)
	}
	env, err := eventbus.UnmarshalEnvelope(got.Data)
	if err != nil {
		t.Fatalf("decode replay: %v", err)
	}
	if env.GetEventId() != evID.String() {
		t.Errorf("replayed event_id = %s, want %s", env.GetEventId(), evID)
	}
}

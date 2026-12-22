package outbox_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
)

// TestDrainResumesStoredTrace pins the retry guarantee: the relay parents its
// publish to the traceparent persisted at write time, so a crash-and-redeliver
// cycle still lands in the original trace.
func TestDrainResumesStoredTrace(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	otel.SetTracerProvider(tp)
	defer func() {
		_ = tp.Shutdown(context.Background())
		otel.SetTracerProvider(noop.NewTracerProvider())
	}()

	producerCtx, producer := tp.Tracer("test").Start(context.Background(), "producer")
	stored := eventbus.TraceHeaders(producerCtx, "corr-1")
	producer.End()

	s := newMemStore()
	agg := uuid.Must(uuid.NewV7())
	if err := s.InsertOutbox(context.Background(), outbox.Event{
		ID: agg, AggregateType: "transfer", AggregateID: agg,
		Subject: "payflow.transfer.initiated.v1", Headers: stored,
	}); err != nil {
		t.Fatal(err)
	}

	var publishedTrace string
	relay := outbox.NewRelay(s, outbox.DefaultConfig(), func(ctx context.Context, _ outbox.Event) error {
		publishedTrace = traceIDOf(ctx)
		return nil
	})
	t.Cleanup(relay.Stop)
	if _, err := relay.Drain(context.Background()); err != nil {
		t.Fatalf("drain: %v", err)
	}

	want := producer.SpanContext().TraceID().String()
	if publishedTrace != want {
		t.Fatalf("relay published trace = %q, want stored %q", publishedTrace, want)
	}
	spans := rec.Ended()
	if len(spans) != 3 {
		t.Fatalf("ended spans = %d, want producer + drain + publish", len(spans))
	}
	byName := map[string]sdktrace.ReadOnlySpan{}
	for _, s := range spans {
		byName[s.Name()] = s
	}
	if byName["outbox.publish"].Parent().TraceID() != producer.SpanContext().TraceID() {
		t.Fatal("publish span must be a child of the stored trace")
	}
	if _, ok := attrValue(byName["outbox.drain"], "outbox.published"); !ok {
		t.Fatalf("drain span attributes = %v", byName["outbox.drain"].Attributes())
	}
}

func traceIDOf(ctx context.Context) string {
	return trace.SpanContextFromContext(ctx).TraceID().String()
}

func attrValue(span interface{ Attributes() []attribute.KeyValue }, key string) (string, bool) {
	for _, a := range span.Attributes() {
		if string(a.Key) == key {
			return a.Value.String(), true
		}
	}
	return "", false
}

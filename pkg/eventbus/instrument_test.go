package eventbus_test

import (
	"context"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/otelx"
)

func TestPublishSpanInjectsTraceparentHeader(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	defer func() { _ = tp.Shutdown(context.Background()) }()

	ctx, span := tp.Tracer("test").Start(context.Background(), "producer")
	defer span.End()

	headers := eventbus.TraceHeaders(ctx, "corr-1")
	got := headers[eventbus.HeaderTraceparent]
	if got == "" {
		t.Fatal("traceparent header missing")
	}
	if want := otelx.Traceparent(ctx); got != want {
		t.Fatalf("traceparent = %q, want the real W3C header %q", got, want)
	}
	if headers[eventbus.HeaderCorrelationID] != "corr-1" {
		t.Fatalf("correlation_id = %q", headers[eventbus.HeaderCorrelationID])
	}
}

func TestConsumerContextExtractsParentAndLinksOlderEvents(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	defer func() { _ = tp.Shutdown(context.Background()) }()

	producerCtx, producer := tp.Tracer("test").Start(context.Background(), "producer")
	headers := eventbus.TraceHeaders(producerCtx, "corr-1")
	reactiveHeaders := eventbus.TraceHeaders(producerCtx, "corr-1")
	reactiveHeaders[eventbus.HeaderReactive] = "true"
	producer.End()

	if eventbus.IsReactive(map[string]string{}) {
		t.Fatal("an event without the reactive header continues the live trace")
	}
	markedHeaders := eventbus.TraceHeaders(eventbus.MarkReactive(context.Background()), "corr-1")
	if !eventbus.IsReactive(markedHeaders) {
		t.Fatal("timeout/expiry worker events must be marked reactive")
	}
	if markedHeaders[eventbus.HeaderReactive] != "true" {
		t.Fatalf("reactive header = %q", markedHeaders[eventbus.HeaderReactive])
	}

	_, consumer := eventbus.ConsumerContext(context.Background(), tp.Tracer("test"), headers, "transfer.initiated", "evt-1")
	consumer.End()
	ended := rec.Ended()[1]
	if ended.Parent().SpanID() != producer.SpanContext().SpanID() {
		t.Fatalf("consumer parent = %s, want producer span %s", ended.Parent().SpanID(), producer.SpanContext().SpanID())
	}

	_, reactive := eventbus.ConsumerContext(context.Background(), tp.Tracer("test"), reactiveHeaders, "ledger.release.requested", "evt-2")
	reactive.End()
	spans := rec.Ended()
	links := spans[2].Links()
	if spans[2].Parent().IsValid() {
		t.Fatal("reactive span must not adopt the producer as parent")
	}
	if len(links) != 1 || links[0].SpanContext.TraceID() != producer.SpanContext().TraceID() {
		t.Fatalf("reactive span should link to the original trace: %v", links)
	}
}

func TestConsumerContextWithoutHeadersIsRoot(t *testing.T) {
	ctx, span := eventbus.ConsumerContext(context.Background(), nil, map[string]string{
		eventbus.HeaderCorrelationID: "corr-1",
	}, "transfer.initiated", "evt-1")
	span.End()
	if tr := otelx.TransferIDFrom(ctx); tr != "corr-1" {
		t.Fatalf("transfer id from headers = %q", tr)
	}
	if eventID := otelx.EventIDFrom(ctx); eventID != "evt-1" {
		t.Fatalf("event id = %q", eventID)
	}
}

package otelx_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/rohmantr/saga-pattern/pkg/otelx"
)

func TestDisabledIsNoop(t *testing.T) {
	tp, err := otelx.New(context.Background(), otelx.Config{})
	if err != nil {
		t.Fatalf("New with empty endpoint: %v", err)
	}
	if tp != nil {
		t.Fatal("want nil provider when endpoint is empty")
	}
	if err := otelx.Shutdown(context.Background(), tp); err != nil {
		t.Fatalf("nil provider shutdown: %v", err)
	}
}

func TestInjectExtractRoundTrip(t *testing.T) {
	tp := sdktrace.NewTracerProvider()
	defer func() { _ = tp.Shutdown(context.Background()) }()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(otelx.Propagator())

	producerCtx, producer := tp.Tracer("test").Start(context.Background(), "produce")
	producer.End()

	if tp := otelx.Traceparent(producerCtx); tp == "" {
		t.Fatal("traceparent not written")
	}
	ctx := otelx.ContextFromHeaders(context.Background(), map[string]string{"traceparent": otelx.Traceparent(producerCtx)})
	if got := trace.SpanContextFromContext(ctx).TraceID(); got != producer.SpanContext().TraceID() {
		t.Fatalf("extracted trace id %s, want %s", got, producer.SpanContext().TraceID())
	}
	if ctx := otelx.ContextFromHeaders(context.Background(), nil); trace.SpanContextFromContext(ctx).IsValid() {
		t.Fatal("empty carrier must yield an invalid span context")
	}
}

func TestLogFields(t *testing.T) {
	if fields := otelx.LogFields(context.Background()); len(fields) != 0 {
		t.Fatalf("context without span should add no fields, got %v", fields)
	}

	tp := sdktrace.NewTracerProvider()
	ctx, span := tp.Tracer("test").Start(context.Background(), "work")
	defer span.End()
	fields := otelx.LogFields(ctx)
	want := map[string]string{
		"trace_id": span.SpanContext().TraceID().String(),
		"span_id":  span.SpanContext().SpanID().String(),
	}
	if len(fields) != len(want) {
		t.Fatalf("fields = %v, want %v", fields, want)
	}
	for k, v := range want {
		if fields[k] != v {
			t.Fatalf("%s = %q, want %q", k, fields[k], v)
		}
	}
}

func TestLinkKeepsOriginalTrace(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	defer func() { _ = tp.Shutdown(context.Background()) }()

	_, original := tp.Tracer("test").Start(context.Background(), "original")
	original.End()

	_, reactive := tp.Tracer("test").Start(context.Background(), "reactive",
		trace.WithLinks(otelx.Link(original.SpanContext(), attribute.String("payflow.link_kind", "reactive"))))
	reactive.End()

	spans := rec.Ended()
	links := spans[1].Links()
	if len(links) != 1 || links[0].SpanContext.TraceID() != original.SpanContext().TraceID() {
		t.Fatalf("links = %v, want one link to trace %s", links, original.SpanContext().TraceID())
	}
	if spans[1].Parent().IsValid() {
		t.Fatal("reactive span must have no parent, only a link")
	}
}

func TestLogHandlerAddsTraceSpanAndIDs(t *testing.T) {
	tp := sdktrace.NewTracerProvider()
	ctx, span := tp.Tracer("test").Start(context.Background(), "work")
	ctx = otelx.WithTransferID(ctx, "0193c000-0000-7000-8000-0000000000aa")
	ctx = otelx.WithEventID(ctx, "0193c000-0000-7000-8000-0000000000bb")

	var buf bytes.Buffer
	log := slog.New(otelx.NewLogHandler(slog.NewJSONHandler(&buf, nil)))
	log.InfoContext(ctx, "hello")
	span.End()

	entry := decodeLine(t, buf.Bytes())
	if entry["trace_id"] != span.SpanContext().TraceID().String() || entry["span_id"] != span.SpanContext().SpanID().String() {
		t.Fatalf("trace fields missing: %v", entry)
	}
	if entry["correlation_id"] != "0193c000-0000-7000-8000-0000000000aa" || entry["event_id"] != "0193c000-0000-7000-8000-0000000000bb" {
		t.Fatalf("correlation/event fields: %v", entry)
	}
	if entry["msg"] != "hello" {
		t.Fatalf("msg = %v", entry["msg"])
	}

	buf.Reset()
	log.Info("without context")
	if e := decodeLine(t, buf.Bytes()); e["trace_id"] != nil || e["correlation_id"] != nil {
		t.Fatalf("background log must not carry trace fields: %v", e)
	}
}

func TestLogHandlerKeepsAttrs(t *testing.T) {
	tp := sdktrace.NewTracerProvider()
	ctx, span := tp.Tracer("test").Start(context.Background(), "work")
	defer span.End()

	var buf bytes.Buffer
	log := slog.New(otelx.NewLogHandler(slog.NewJSONHandler(&buf, nil))).With("service", "transfer")
	log.InfoContext(ctx, "hello", "transfer_id", "t1")

	entry := decodeLine(t, buf.Bytes())
	if entry["service"] != "transfer" || entry["transfer_id"] != "t1" {
		t.Fatalf("attrs lost: %v", entry)
	}
}

func decodeLine(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var entry map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(raw), &entry); err != nil {
		t.Fatalf("not a JSON line: %v (%s)", err, raw)
	}
	return entry
}

var _ = trace.SpanFromContext

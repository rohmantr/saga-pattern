package logger

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/rohmantr/saga-pattern/pkg/otelx"
)

func TestNew(t *testing.T) {
	tests := []struct {
		level   string
		wantErr bool
	}{
		{level: ""},
		{level: "info"},
		{level: "DEBUG"},
		{level: "bogus", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.level, func(t *testing.T) {
			var buf bytes.Buffer
			l, err := New(&buf, tt.level)
			if tt.wantErr {
				if err == nil {
					t.Fatal("want error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			l.Info("hello", "k", "v")
			if !strings.Contains(buf.String(), `"msg":"hello"`) {
				t.Fatalf("output missing message: %s", buf.String())
			}
			var entry map[string]any
			if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
				t.Fatalf("output is not JSON: %v", err)
			}
		})
	}
}

// TestContextFields pins that New goes through the otelx handler: the service
// binaries must get trace_id/span_id/correlation_id without changing call sites.
func TestContextFields(t *testing.T) {
	var buf bytes.Buffer
	l, err := New(&buf, "info")
	if err != nil {
		t.Fatal(err)
	}
	ctx := otelx.WithTransferID(context.Background(), "transfer-1")
	ctx = otelx.WithEventID(ctx, "event-1")
	l.InfoContext(ctx, "hello")
	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("output is not JSON: %v", err)
	}
	if entry["correlation_id"] != "transfer-1" || entry["event_id"] != "event-1" {
		t.Fatalf("context fields missing: %v", entry)
	}
}

func TestLevelFiltering(t *testing.T) {
	var buf bytes.Buffer
	l, err := New(&buf, "error")
	if err != nil {
		t.Fatal(err)
	}
	l.Info("suppressed")
	if buf.Len() != 0 {
		t.Fatalf("info logged at error level: %s", buf.String())
	}
	l.Error("kept")
	if !strings.Contains(buf.String(), "kept") {
		t.Fatalf("error not logged: %s", buf.String())
	}
}

// A production-style line inside a span must carry trace_id and span_id, which
// only happens when call sites use the *Context variants.
func TestContextLineInsideSpanCarriesTraceFields(t *testing.T) {
	tp := sdktrace.NewTracerProvider()
	ctx, span := tp.Tracer("test").Start(context.Background(), "work")
	defer span.End()
	ctx = otelx.WithTransferID(ctx, "transfer-1")

	var buf bytes.Buffer
	l, err := New(&buf, "info")
	if err != nil {
		t.Fatal(err)
	}
	l.InfoContext(ctx, "consumer message failed")

	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("output is not JSON: %v", err)
	}
	if entry["trace_id"] != span.SpanContext().TraceID().String() {
		t.Errorf("trace_id = %v, want %s", entry["trace_id"], span.SpanContext().TraceID())
	}
	if entry["span_id"] != span.SpanContext().SpanID().String() {
		t.Errorf("span_id = %v, want %s", entry["span_id"], span.SpanContext().SpanID())
	}
	if entry["correlation_id"] != "transfer-1" {
		t.Errorf("correlation_id = %v, want transfer-1", entry["correlation_id"])
	}
}

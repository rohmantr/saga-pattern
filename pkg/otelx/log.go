package otelx

import (
	"context"
	"log/slog"

	"go.opentelemetry.io/otel/trace"
)

type ctxKey int

const (
	transferIDKey ctxKey = iota
	eventIDKey
)

// WithTransferID carries the transfer id as the log correlation id.
func WithTransferID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, transferIDKey, id)
}

// TransferIDFrom returns the transfer id carried by ctx, or "".
func TransferIDFrom(ctx context.Context) string {
	id, _ := ctx.Value(transferIDKey).(string)
	return id
}

// WithEventID carries the event id of the message being handled.
func WithEventID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, eventIDKey, id)
}

// EventIDFrom returns the event id carried by ctx, or "".
func EventIDFrom(ctx context.Context) string {
	id, _ := ctx.Value(eventIDKey).(string)
	return id
}

// LogFields returns the trace and correlation fields for ctx. Callers that
// hand-roll slog records (outside the handler) can use it to stay consistent.
func LogFields(ctx context.Context) map[string]string {
	fields := make(map[string]string, 4)
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		fields["trace_id"] = sc.TraceID().String()
		fields["span_id"] = sc.SpanID().String()
	}
	if id := TransferIDFrom(ctx); id != "" {
		fields["correlation_id"] = id
	}
	if id := EventIDFrom(ctx); id != "" {
		fields["event_id"] = id
	}
	return fields
}

// NewLogHandler wraps h so every record written with InfoContext et al. gains
// trace_id, span_id, correlation_id (transfer id) and event_id from ctx.
func NewLogHandler(h slog.Handler) slog.Handler {
	return &logHandler{inner: h}
}

type logHandler struct{ inner slog.Handler }

func (h *logHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h *logHandler) Handle(ctx context.Context, r slog.Record) error {
	for k, v := range LogFields(ctx) {
		r.AddAttrs(slog.String(k, v))
	}
	return h.inner.Handle(ctx, r)
}

func (h *logHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &logHandler{inner: h.inner.WithAttrs(attrs)}
}

func (h *logHandler) WithGroup(name string) slog.Handler {
	return &logHandler{inner: h.inner.WithGroup(name)}
}

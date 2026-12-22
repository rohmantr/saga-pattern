package eventbus

import (
	"context"

	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/rohmantr/saga-pattern/pkg/otelx"
)

// TraceHeaders returns the W3C traceparent and correlation_id headers for an outbox event.
func TraceHeaders(ctx context.Context, correlationID string) map[string]string {
	h := map[string]string{}
	if tp := otelx.Traceparent(ctx); tp != "" {
		h[HeaderTraceparent] = tp
	}
	if correlationID != "" {
		h[HeaderCorrelationID] = correlationID
	}
	if isReactiveContext(ctx) {
		h[HeaderReactive] = "true"
	}
	return h
}

// HeaderReactive marks an event written by a timeout/expiry worker, so its
// consumer links to the original trace instead of adopting it as a parent.
const HeaderReactive = "payflow_reactive"

// IsReactive reports whether an event is a background reaction. The flag is
// per message, not per type: ledger.hold.requested is the normal saga step when
// the transfer is live and a reaction only when the timeout worker emits it.
func IsReactive(headers map[string]string) bool {
	return headers[HeaderReactive] == "true"
}

// MarkReactive records on ctx that the outbox events written under it come
// from a background worker; TraceHeaders then stamps the header.
func MarkReactive(ctx context.Context) context.Context {
	return context.WithValue(ctx, reactiveKey{}, true)
}

type reactiveKey struct{}

func isReactiveContext(ctx context.Context) bool {
	v, _ := ctx.Value(reactiveKey{}).(bool)
	return v
}

// ConsumeSpan decodes msg and starts its consume span. The caller ends the span.
func ConsumeSpan(ctx context.Context, tracer trace.Tracer, msg jetstream.Msg) (context.Context, trace.Span) {
	var eventType, eventID string
	if env, err := UnmarshalEnvelope(msg.Data()); err == nil {
		eventType, eventID = env.GetEventType(), env.GetEventId()
	}
	headers := map[string]string{}
	for k := range msg.Headers() {
		headers[k] = msg.Headers().Get(k)
	}
	return ConsumerContext(ctx, tracer, headers, eventType, eventID)
}

// ConsumerContext extracts the W3C parent from headers for the consumer work.
// Reactive events are started as a linked span in the caller's context. The
// returned context always carries the correlation id (transfer) and event id,
// and the started span; the caller must end it.
func ConsumerContext(ctx context.Context, tracer trace.Tracer, headers map[string]string, eventType, eventID string) (context.Context, trace.Span) {
	if tracer == nil {
		tracer = otel.Tracer("saga-pattern")
	}
	if corr := headers[HeaderCorrelationID]; corr != "" {
		ctx = otelx.WithTransferID(ctx, corr)
	}
	if eventID != "" {
		ctx = otelx.WithEventID(ctx, eventID)
	}
	parentCtx := otelx.ContextFromHeaders(ctx, headers)
	opts := []trace.SpanStartOption{}
	if IsReactive(headers) {
		if sc := trace.SpanContextFromContext(parentCtx); sc.IsValid() {
			opts = append(opts, trace.WithLinks(otelx.Link(sc, attribute.String("payflow.link_kind", "reactive"))))
			parentCtx = ctx
		}
	}
	spanCtx, span := tracer.Start(parentCtx, "consume "+eventType, opts...)
	// Log fields must come from the consumer span, not from the producer's.
	return otelx.WithEventID(otelx.WithTransferID(spanCtx, otelx.TransferIDFrom(ctx)), eventID), span
}

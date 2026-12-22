// Package otelx provides the shared trace configuration for every service:
// provider, W3C propagator, resource, and the context helpers that connect
// traces to structured logs and saga events.
package otelx

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/rohmantr/saga-pattern/pkg/config"
)

// HeaderTraceparent is the W3C trace context header persisted with outbox events.
const HeaderTraceparent = "traceparent"

// Config is the tracing configuration read from the environment.
type Config struct {
	ServiceName string
	Version     string
	Environment string
	Endpoint    string
	SampleRatio float64
}

// LoadConfig reads OTEL_* settings. An empty endpoint disables tracing.
func LoadConfig(serviceName string) (Config, error) {
	cfg := Config{
		ServiceName: serviceName,
		Version:     config.String("OTEL_SERVICE_VERSION", "dev"),
		Environment: config.String("APP_ENV", "dev"),
		Endpoint:    config.String("OTEL_EXPORTER_OTLP_ENDPOINT", ""),
		SampleRatio: 1.0,
	}
	if raw := config.String("OTEL_TRACES_SAMPLER_ARG", ""); raw != "" {
		ratio, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			return Config{}, fmt.Errorf("config: OTEL_TRACES_SAMPLER_ARG: %w", err)
		}
		if ratio < 0 || ratio > 1 {
			return Config{}, fmt.Errorf("config: OTEL_TRACES_SAMPLER_ARG must be between 0 and 1, got %v", ratio)
		}
		cfg.SampleRatio = ratio
	}
	return cfg, nil
}

// New builds the tracer provider, or nil when the endpoint is empty. With a
// nil provider the global no-op tracer keeps span calls cheap and exports
// nothing, so services run unchanged without an observability backend.
func New(ctx context.Context, cfg Config) (*sdktrace.TracerProvider, error) {
	otel.SetTextMapPropagator(Propagator())
	if cfg.Endpoint == "" {
		return nil, nil
	}
	// JSON keeps the exporter debuggable by any HTTP receiver (the e2e fake
	// receiver parses it without the OTLP protobuf schema).
	exp, err := otlptracehttp.New(ctx,
		otlptracehttp.WithEndpointURL(cfg.Endpoint),
		otlptracehttp.WithEncoding(otlptracehttp.EncodingJSON),
	)
	if err != nil {
		return nil, fmt.Errorf("otelx: exporter: %w", err)
	}
	res, err := resource.New(ctx, resource.WithAttributes(
		attribute.String("service.name", cfg.ServiceName),
		attribute.String("service.version", cfg.Version),
		attribute.String("deployment.environment.name", cfg.Environment),
	))
	if err != nil {
		return nil, fmt.Errorf("otelx: resource: %w", err)
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.SampleRatio))),
		sdktrace.WithBatcher(exp),
	)
	otel.SetTracerProvider(tp)
	return tp, nil
}

// Shutdown flushes and closes the provider; a nil provider is a no-op.
func Shutdown(ctx context.Context, tp *sdktrace.TracerProvider) error {
	if tp == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return tp.Shutdown(ctx)
}

// Propagator is the W3C trace context propagator used across processes.
func Propagator() propagation.TextMapPropagator {
	return propagation.TraceContext{}
}

// Inject writes the current span context into a carrier.
func Inject(ctx context.Context, carrier propagation.TextMapCarrier) {
	Propagator().Inject(ctx, carrier)
}

// Extract returns the parent context from a carrier, or ctx unchanged.
func Extract(ctx context.Context, carrier propagation.TextMapCarrier) context.Context {
	return Propagator().Extract(ctx, carrier)
}

// Link attaches a span context as a link rather than as a parent.
func Link(sc trace.SpanContext, attrs ...attribute.KeyValue) trace.Link {
	return trace.Link{SpanContext: sc, Attributes: attrs}
}

// ContextFromHeaders returns ctx with the W3C parent carried in headers.
func ContextFromHeaders(ctx context.Context, headers map[string]string) context.Context {
	h := propagation.HeaderCarrier{}
	for k, v := range headers {
		if v != "" {
			h.Set(k, v)
		}
	}
	return Extract(ctx, h)
}

// Traceparent returns the W3C header to persist with an outbox event, or ""
// when the span is not recording (tracing disabled or unsampled).
func Traceparent(ctx context.Context) string {
	h := propagation.HeaderCarrier{}
	Inject(ctx, h)
	return h.Get(HeaderTraceparent)
}

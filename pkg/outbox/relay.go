package outbox

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/rohmantr/saga-pattern/pkg/config"
	"github.com/rohmantr/saga-pattern/pkg/metrics"
	"github.com/rohmantr/saga-pattern/pkg/otelx"
)

// Config tunes the polling relay.
type Config struct {
	PollInterval time.Duration
	BatchSize    int
	// Service labels outbox_pending and outbox_publish_lag_seconds.
	Service string
}

// DefaultConfig returns 100ms poll and batch 100.
func DefaultConfig() Config {
	return Config{PollInterval: 100 * time.Millisecond, BatchSize: 100}
}

// LoadConfig reads OUTBOX_POLL_INTERVAL and OUTBOX_BATCH_SIZE from the environment.
func LoadConfig() (Config, error) {
	cfg := DefaultConfig()
	poll, err := config.Duration("OUTBOX_POLL_INTERVAL", cfg.PollInterval)
	if err != nil {
		return Config{}, err
	}
	if poll <= 0 {
		return Config{}, errors.New("config: OUTBOX_POLL_INTERVAL must be > 0")
	}
	cfg.PollInterval = poll

	batch, err := config.Int("OUTBOX_BATCH_SIZE", cfg.BatchSize)
	if err != nil {
		return Config{}, err
	}
	if batch <= 0 {
		return Config{}, errors.New("config: OUTBOX_BATCH_SIZE must be > 0")
	}
	cfg.BatchSize = batch
	return cfg, nil
}

// PublishFunc publishes an outbox event to the broker.
type PublishFunc func(ctx context.Context, event Event) error

// Relay polls unpublished outbox rows and publishes them.
type Relay struct {
	store    Store
	publish  PublishFunc
	cfg      Config
	stop     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// NewRelay creates a relay. A nil publishFunc marks rows published without
// a broker (degraded mode).
func NewRelay(store Store, cfg Config, publish PublishFunc) *Relay {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = DefaultConfig().BatchSize
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultConfig().PollInterval
	}
	if publish == nil {
		publish = func(context.Context, Event) error { return nil }
	}
	return &Relay{
		store:   store,
		publish: publish,
		cfg:     cfg,
		stop:    make(chan struct{}),
	}
}

// Start begins the polling loop. Safe to call once.
func (r *Relay) Start(ctx context.Context) {
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		ticker := time.NewTicker(r.cfg.PollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-r.stop:
				return
			case <-ticker.C:
				for {
					n, err := r.Drain(ctx)
					if err != nil || n == 0 || ctx.Err() != nil {
						break
					}
					select {
					case <-r.stop:
						return
					default:
					}
				}
			}
		}
	}()
}

// Stop signals the loop to stop and waits for any active batch to finish.
func (r *Relay) Stop() {
	r.stopOnce.Do(func() { close(r.stop) })
	r.wg.Wait()
}

// Drain claims one batch inside a transaction, publishes each event in order,
// and marks published rows before committing.
func (r *Relay) Drain(ctx context.Context) (int, error) {
	if ps, ok := r.store.(PendingStore); ok {
		if n, err := ps.PendingOutbox(ctx); err == nil {
			metrics.SetOutboxPending(r.cfg.Service, n)
		}
	}
	// Resolve the tracer per drain so a provider installed after NewRelay
	// (tests, or any future re-init) is still honoured.
	tracer := otel.Tracer("saga-pattern/outbox")

	var published int
	var pubErr error
	var span trace.Span
	err := r.store.RunRelayTx(ctx, func(tx RelayTx) error {
		events, err := tx.ClaimUnpublished(ctx, r.cfg.BatchSize)
		if err != nil {
			return err
		}
		if len(events) == 0 {
			return nil
		}
		// Only a drain with work gets a span: the poller ticks every 100ms.
		ctx, span = tracer.Start(ctx, "outbox.drain", trace.WithAttributes(
			attribute.Int("outbox.batch_size", r.cfg.BatchSize),
		))
		for _, e := range events {
			pubCtx := otelx.ContextFromHeaders(ctx, e.Headers)
			pubCtx, pubSpan := tracer.Start(pubCtx, "outbox.publish", trace.WithAttributes(
				attribute.String("outbox.event_id", e.ID.String()),
				attribute.String("outbox.subject", e.Subject),
			))
			if corr := e.Headers["correlation_id"]; corr != "" {
				pubCtx = otelx.WithTransferID(pubCtx, corr)
			}
			err := r.publish(pubCtx, e)
			pubSpan.End()
			if err != nil {
				pubErr = fmt.Errorf("outbox: publish %s: %w", e.ID, err)
				return nil
			}
			if err := tx.MarkPublished(ctx, e.ID); err != nil {
				return fmt.Errorf("outbox: mark %s published: %w", e.ID, err)
			}
			metrics.ObserveOutboxPublishLag(r.cfg.Service, time.Since(e.CreatedAt))
			published++
		}
		return nil
	})
	if span != nil {
		defer span.End()
		if err != nil {
			span.RecordError(err)
			return published, err
		}
		if pubErr != nil {
			span.RecordError(pubErr)
		}
		span.SetAttributes(attribute.Int("outbox.published", published))
	}
	return published, pubErr
}

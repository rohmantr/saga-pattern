package outbox

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/rohmantr/saga-pattern/pkg/config"
)

// Config tunes the polling relay.
type Config struct {
	PollInterval time.Duration
	BatchSize    int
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
	return &Relay{store: store, publish: publish, cfg: cfg, stop: make(chan struct{})}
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
	var published int
	var pubErr error
	err := r.store.RunRelayTx(ctx, func(tx RelayTx) error {
		events, err := tx.ClaimUnpublished(ctx, r.cfg.BatchSize)
		if err != nil {
			return err
		}
		for _, e := range events {
			if err := r.publish(ctx, e); err != nil {
				pubErr = fmt.Errorf("outbox: publish %s: %w", e.ID, err)
				return nil
			}
			if err := tx.MarkPublished(ctx, e.ID); err != nil {
				return fmt.Errorf("outbox: mark %s published: %w", e.ID, err)
			}
			published++
		}
		return nil
	})
	if err != nil {
		return published, err
	}
	return published, pubErr
}

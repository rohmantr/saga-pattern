package app

import (
	"context"
	"time"
)

const cleanupBatch = 1000

type CleanupStore interface {
	DeleteExpiredIdempotencyKeys(ctx context.Context, limit int32) (int64, error)
}

// Cleanup removes expired idempotency keys in bounded batches so a large
// backlog never holds one long lock.
type Cleanup struct {
	store CleanupStore
	batch int32
}

func NewCleanup(store CleanupStore) *Cleanup {
	return &Cleanup{store: store, batch: cleanupBatch}
}

// Drain deletes expired keys until a partial batch proves there is no more.
func (c *Cleanup) Drain(ctx context.Context) (int64, error) {
	var total int64
	for {
		deleted, err := c.store.DeleteExpiredIdempotencyKeys(ctx, c.batch)
		if err != nil {
			return total, err
		}
		total += deleted
		if deleted < int64(c.batch) {
			return total, nil
		}
	}
}

// RunCleanup invokes pass every interval until ctx is cancelled.
func RunCleanup(ctx context.Context, interval time.Duration, pass func(context.Context)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pass(ctx)
		}
	}
}

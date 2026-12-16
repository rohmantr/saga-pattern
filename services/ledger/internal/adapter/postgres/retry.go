package postgres

import (
	"context"
	"math/rand/v2"
	"time"
)

const maxAttempts = 4

func sleepBackoff(ctx context.Context, attempt int) error {
	base := min(5<<uint(attempt-1), 50) // 5, 10, 20 ms capped at 50
	//nolint:gosec // jitter only, not security-sensitive
	delay := time.Duration(base+rand.IntN(5)) * time.Millisecond
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

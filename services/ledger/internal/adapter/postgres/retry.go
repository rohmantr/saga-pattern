package postgres

import (
	"context"
	"crypto/rand"
	"math/big"
	"time"
)

// jitterMillis returns crypto-random [0,max) so concurrent retries do not herd.
func jitterMillis(max int64) time.Duration {
	n, err := rand.Int(rand.Reader, big.NewInt(max))
	if err != nil {
		return 0
	}
	return time.Duration(n.Int64()) * time.Millisecond
}

const maxAttempts = 4

func sleepBackoff(ctx context.Context, attempt int) error {
	base := min(5<<uint(attempt-1), 50) // 5, 10, 20 ms capped at 50
	delay := time.Duration(base)*time.Millisecond + jitterMillis(5)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

package app

import "time"

// DefaultBreakerCooldown is how long delivery is held once the breaker opens.
const DefaultBreakerCooldown = 30 * time.Second

// breakerFailureThreshold is the number of consecutive failures that opens the
// breaker for one target.
const breakerFailureThreshold = 5

// breaker stops sending to a target that keeps failing. State is per process:
// every notificationd instance keeps its own breaker.
type breaker struct {
	cooldown  time.Duration
	failures  int
	openUntil time.Time
	probing   bool
}

func newBreaker(cooldown time.Duration) *breaker { return &breaker{cooldown: cooldown} }

// allow reports whether a delivery may be attempted now. While open it denies
// everything; once the cooldown has elapsed it admits a single probe.
func (b *breaker) allow(now time.Time) bool {
	if b.openUntil.IsZero() {
		return true
	}
	if now.Before(b.openUntil) {
		return false
	}
	if b.probing {
		return false
	}
	b.probing = true
	return true
}

func (b *breaker) success() {
	b.failures = 0
	b.openUntil = time.Time{}
	b.probing = false
}

func (b *breaker) failure(now time.Time) {
	b.failures++
	if b.probing || b.failures >= breakerFailureThreshold {
		b.failures = 0
		b.probing = false
		b.openUntil = now.Add(b.cooldown)
	}
}

// deferral reports how long a notification should wait while the breaker is
// open, so it is retried once the cooldown elapses.
func (b *breaker) deferral(now time.Time) time.Duration {
	if wait := b.openUntil.Sub(now); wait > 0 {
		return wait
	}
	return b.cooldown
}

package app

import (
	"testing"
	"time"
)

func TestBreakerOpensAfterConsecutiveFailures(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	b := newBreaker(30 * time.Second)

	for i := range breakerFailureThreshold {
		if !b.allow(now) {
			t.Fatalf("allow before failure %d = false, want true", i+1)
		}
		b.failure(now)
	}

	if b.allow(now) {
		t.Fatal("allow with the breaker open = true, want false")
	}
	if got := b.deferral(now); got != 30*time.Second {
		t.Errorf("deferral = %s, want 30s", got)
	}
}

func TestBreakerSuccessResets(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	b := newBreaker(30 * time.Second)

	for range breakerFailureThreshold - 1 {
		b.failure(now)
	}
	b.success()
	for range breakerFailureThreshold - 1 {
		b.failure(now)
	}

	if !b.allow(now) {
		t.Fatal("allow after success reset and fewer failures = false, want true")
	}
}

func TestBreakerHalfOpenAdmitsOneProbe(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	b := newBreaker(30 * time.Second)

	for range breakerFailureThreshold {
		b.failure(now)
	}
	after := now.Add(30 * time.Second)

	if !b.allow(after) {
		t.Fatal("allow after cooldown = false, want one probe")
	}
	if b.allow(after) {
		t.Fatal("second allow while the probe runs = true, want false")
	}

	b.failure(after)
	if b.allow(after) {
		t.Fatal("allow after a failed probe = true, want false")
	}
	if b.allow(after.Add(30 * time.Second)) == false {
		t.Fatal("allow after another cooldown = false, want a probe again")
	}
}

func TestBreakerProbeSuccessCloses(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	b := newBreaker(30 * time.Second)

	for range breakerFailureThreshold {
		b.failure(now)
	}
	b.success()

	if !b.allow(now) {
		t.Fatal("allow after a successful probe = false, want true")
	}
	if got := b.deferral(now); got != 30*time.Second {
		t.Errorf("deferral with the breaker closed = %s, want the cooldown", got)
	}
}

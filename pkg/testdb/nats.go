package testdb

import (
	"context"
	"io"
	"testing"
	"time"

	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"
)

// NATS starts an isolated NATS JetStream container for the test and returns its URL.
func NATS(t testing.TB) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	ctr, err := tcnats.Run(ctx, "nats:2.15-alpine")
	if err != nil {
		t.Fatalf("testdb: start nats: %v", err)
	}
	t.Cleanup(func() {
		_ = ctr.Terminate(context.Background())
	})
	url, err := ctr.ConnectionString(ctx)
	if err != nil {
		t.Fatalf("testdb: nats connection string: %v", err)
	}
	return url
}

// NATSWithConfig starts a NATS JetStream container using config (the shipped
// nats.conf), so tests exercise the real ACLs. ConnectionString returns the
// bare URL; credentials are supplied by the caller.
func NATSWithConfig(t testing.TB, config io.Reader) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	ctr, err := tcnats.Run(ctx, "nats:2.15-alpine", tcnats.WithConfigFile(config))
	if err != nil {
		t.Fatalf("testdb: start nats: %v", err)
	}
	t.Cleanup(func() {
		_ = ctr.Terminate(context.Background())
	})
	url, err := ctr.ConnectionString(ctx)
	if err != nil {
		t.Fatalf("testdb: nats connection string: %v", err)
	}
	return url
}

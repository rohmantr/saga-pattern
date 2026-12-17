package testdb

import (
	"context"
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

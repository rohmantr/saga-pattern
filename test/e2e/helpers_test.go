package e2e_test

import (
	"context"
	"os/exec"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rohmantr/saga-pattern/pkg/testdb"
	ledgermigrations "github.com/rohmantr/saga-pattern/services/ledger/migrations"
	transfermigrations "github.com/rohmantr/saga-pattern/services/transfer/migrations"
)

const (
	ledgerPkg   = "./services/ledger/cmd/ledgerd"
	transferPkg = "./services/transfer/cmd/transferd"
)

func ledgerDB(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	pool, dsn := testdb.Schema(t)
	if err := ledgermigrations.Up(dsn); err != nil {
		t.Fatalf("ledger migrate: %v", err)
	}
	return pool, dsn
}

func transferDB(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	pool, dsn := testdb.Schema(t)
	if err := transfermigrations.Up(dsn); err != nil {
		t.Fatalf("transfer migrate: %v", err)
	}
	return pool, dsn
}

// proc is a running service plus the env it was started with, so it can be restarted.
type proc struct {
	addr string
	env  map[string]string
	pkg  string
	cmd  *exec.Cmd
}

func startLedger(t *testing.T, ctx context.Context, dsn, natsURL string, extra map[string]string) *proc {
	t.Helper()
	return startProcess(t, ctx, ledgerPkg, withDefaults(map[string]string{
		"DATABASE_URL": dsn, "APP_ENV": "dev", "NATS_URL": natsURL,
		"OUTBOX_POLL_INTERVAL": "50ms",
	}, extra))
}

func startTransfer(t *testing.T, ctx context.Context, dsn, natsURL string, extra map[string]string) *proc {
	t.Helper()
	return startProcess(t, ctx, transferPkg, withDefaults(map[string]string{
		"DATABASE_URL": dsn, "APP_ENV": "dev", "NATS_URL": natsURL,
		"OUTBOX_POLL_INTERVAL": "50ms", "RISK_STUB_ENABLED": "true",
		"TRANSFER_DEADLINE": "30s", "TIMEOUT_SCAN_INTERVAL": "1s",
	}, extra))
}

func startProcess(t *testing.T, ctx context.Context, pkg string, env map[string]string) *proc {
	t.Helper()
	if env["HTTP_ADDR"] == "" {
		env["HTTP_ADDR"] = freeAddr(t)
	}
	cmd := startService(t, ctx, repoRoot(t), pkg, env)
	waitHealthy(t, ctx, "http://"+env["HTTP_ADDR"]+"/healthz")
	return &proc{addr: env["HTTP_ADDR"], env: env, pkg: pkg, cmd: cmd}
}

// restart kills the process group and starts it again on the same address.
func (p *proc) restart(t *testing.T, ctx context.Context) *proc {
	t.Helper()
	killProcessGroup(t, p.cmd)
	return startProcess(t, ctx, p.pkg, p.env)
}

func withDefaults(base, extra map[string]string) map[string]string {
	for k, v := range extra {
		base[k] = v
	}
	return base
}

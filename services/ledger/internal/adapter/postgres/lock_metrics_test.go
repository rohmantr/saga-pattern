package postgres_test

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/rohmantr/saga-pattern/pkg/testdb"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/adapter/postgres"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/app"
	"github.com/rohmantr/saga-pattern/services/ledger/migrations"
)

// TRD 14.2: time spent waiting on row locks is measured, without a transfer id.
func TestLockAccountsRecordsLockWait(t *testing.T) {
	pool := testdb.Pool(t, migrations.Up)
	store := postgres.New(pool)
	ctx := context.Background()

	before := sampleCount(t, "payflow_db_lock_wait_seconds", "ledger-service")
	if err := store.RunTx(ctx, func(tx app.Tx) error {
		_, err := tx.LockAccounts(ctx, nil)
		return err
	}); err != nil {
		t.Fatalf("run tx: %v", err)
	}
	if after := sampleCount(t, "payflow_db_lock_wait_seconds", "ledger-service"); after != before+1 {
		t.Errorf("lock wait samples %d -> %d, want +1", before, after)
	}
}

func sampleCount(t *testing.T, name, service string) uint64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, m := range family.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "service" && l.GetValue() == service {
					return m.GetHistogram().GetSampleCount()
				}
			}
		}
	}
	return 0
}

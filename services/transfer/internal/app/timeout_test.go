package app_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/pkg/testdb"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/adapter/postgres"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/app"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/domain"
	"github.com/rohmantr/saga-pattern/services/transfer/migrations"
)

// TRD v1 11.4.
func TestConcurrentTimeoutWorkersApplyOneTransition(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	store := postgres.New(pool)
	svc := app.New(store, -time.Second, time.Hour)

	transferID := createDueTransfer(t, ctx, svc)

	var wg sync.WaitGroup
	results := make([]int, 2)
	errs := make([]error, 2)
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = svc.RunTimeoutOnce(ctx, 10)
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("worker %d: %v", i, err)
		}
	}
	if total := results[0] + results[1]; total != 1 {
		t.Fatalf("timed out transfers = %d (workers %v), want 1", total, results)
	}

	var failedHistory int
	if err := pool.QueryRow(ctx,
		"SELECT count(*) FROM transfer_status_history WHERE transfer_id = $1 AND to_status = 'FAILED'", transferID).Scan(&failedHistory); err != nil {
		t.Fatalf("count history: %v", err)
	}
	if failedHistory != 1 {
		t.Errorf("FAILED history rows = %d, want 1", failedHistory)
	}
	for _, subject := range []string{eventbus.SubjectLedgerReleaseRequested, eventbus.SubjectTransferFailed} {
		var n int
		if err := pool.QueryRow(ctx,
			"SELECT count(*) FROM outbox WHERE subject = $1 AND aggregate_id = $2", subject, transferID).Scan(&n); err != nil {
			t.Fatalf("count %s: %v", subject, err)
		}
		if n != 1 {
			t.Errorf("%s rows = %d, want 1", subject, n)
		}
	}
}

func createDueTransfer(t *testing.T, ctx context.Context, svc *app.Service) uuid.UUID {
	t.Helper()
	res, err := svc.Create(ctx, domain.CreateInput{
		UserID:            uuid.Must(uuid.NewV7()),
		SenderAccountID:   uuid.Must(uuid.NewV7()),
		ReceiverAccountID: uuid.Must(uuid.NewV7()),
		Amount:            money.Amount(5_000),
		Currency:          domain.CurrencyIDR,
		IdempotencyKey:    uuid.NewString(),
	}, func(domain.Transfer) (int, []byte, error) { return 202, nil, nil })
	if err != nil {
		t.Fatalf("create transfer: %v", err)
	}
	return res.TransferID
}

package postgres_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"pgregory.net/rapid"

	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/pkg/testdb"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/adapter/postgres"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/app"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/domain"
	"github.com/rohmantr/saga-pattern/services/ledger/migrations"
)

// T-03: 100 goroutines compete for a balance that only funds one transfer.
func TestConcurrentHoldSingleWinner(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	svc := app.New(postgres.New(pool), time.Minute)
	sender := mustCreateAccount(t, svc)
	receiver := mustCreateAccount(t, svc)
	topUp(t, svc, sender.ID, 1_000)

	const workers = 100
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[i] = svc.Hold(ctx, app.HoldInput{
				TransferID: uuid.Must(uuid.NewV7()),
				SenderID:   sender.ID,
				ReceiverID: receiver.ID,
				Amount:     1_000,
			})
		}()
	}
	wg.Wait()

	ok := 0
	for i, err := range errs {
		switch {
		case err == nil:
			ok++
		case !errors.Is(err, domain.ErrInsufficientFunds):
			t.Errorf("worker %d: unexpected error %v", i, err)
		}
	}
	if ok != 1 {
		t.Fatalf("successful holds = %d, want exactly 1", ok)
	}
	wantBalance(t, pool, sender.ID, 1_000)
	wantHeld(t, pool, sender.ID, 1_000)
	checkInvariants(t, pool)
}

// T-11: A→B and B→A transfers run concurrently; lock ordering must prevent
// unrecoverable deadlocks.
func TestBidirectionalTransfersNoDeadlock(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	svc := app.New(postgres.New(pool), time.Minute)
	a := mustCreateAccount(t, svc)
	b := mustCreateAccount(t, svc)
	topUp(t, svc, a.ID, 1_000_000)
	topUp(t, svc, b.ID, 1_000_000)

	run := func(sender, receiver uuid.UUID) error {
		id := newID(t)
		if _, err := svc.Hold(ctx, app.HoldInput{TransferID: id, SenderID: sender, ReceiverID: receiver, Amount: 100}); err != nil {
			return err
		}
		_, err := svc.Capture(ctx, id, receiver)
		return err
	}

	const iterations = 1_000
	for i := range iterations {
		var wg sync.WaitGroup
		errs := make([]error, 2)
		wg.Add(2)
		go func() { defer wg.Done(); errs[0] = run(a.ID, b.ID) }()
		go func() { defer wg.Done(); errs[1] = run(b.ID, a.ID) }()
		wg.Wait()
		for j, err := range errs {
			if err != nil {
				t.Fatalf("iteration %d direction %d: %v", i, j, err)
			}
		}
	}

	wantBalance(t, pool, a.ID, 1_000_000)
	wantBalance(t, pool, b.ID, 1_000_000)
	checkInvariants(t, pool)
}

func TestPropertyInvariants(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	svc := app.New(postgres.New(pool), time.Minute)

	rapid.Check(t, func(t *rapid.T) {
		sender := mustCreateAccount(t, svc)
		receiver := mustCreateAccount(t, svc)
		balance := money.Amount(rapid.IntRange(1, 100_000).Draw(t, "balance"))
		topUp(t, svc, sender.ID, balance)

		for range rapid.IntRange(1, 8).Draw(t, "operations") {
			amount := money.Amount(rapid.IntRange(1, 50_000).Draw(t, "amount"))
			id, err := domain.NewID()
			if err != nil {
				t.Fatalf("new id: %v", err)
			}
			if _, err := svc.Hold(ctx, app.HoldInput{
				TransferID: id,
				SenderID:   sender.ID,
				ReceiverID: receiver.ID,
				Amount:     amount,
				Fee:        money.Amount(rapid.IntRange(0, 500).Draw(t, "fee")),
			}); err != nil {
				if errors.Is(err, domain.ErrInsufficientFunds) {
					continue
				}
				t.Fatalf("hold: %v", err)
			}
			switch rapid.IntRange(0, 2).Draw(t, "outcome") {
			case 0:
				if _, err := svc.Release(ctx, id); err != nil {
					t.Fatalf("release: %v", err)
				}
			case 1:
				if _, err := svc.Capture(ctx, id, receiver.ID); err != nil {
					t.Fatalf("capture: %v", err)
				}
			}
		}
	})

	checkInvariants(t, pool)
}

func checkInvariants(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	checks := map[string]string{
		"I-1 unbalanced transactions": `
			SELECT count(*) FROM (
				SELECT transaction_id FROM ledger_entries
				GROUP BY transaction_id
				HAVING COALESCE(SUM(CASE direction WHEN 'DEBIT' THEN entry_amount ELSE -entry_amount END), 0) <> 0
			) bad`,
		"I-2 balance <> sum(entries)": `
			SELECT count(*) FROM accounts a
			WHERE a.balance <> COALESCE((
				SELECT SUM(CASE e.direction WHEN 'CREDIT' THEN e.entry_amount ELSE -e.entry_amount END)
				FROM ledger_entries e WHERE e.account_id = a.id), 0)`,
		"I-3 user balance/held bounds": `
			SELECT count(*) FROM accounts
			WHERE type = 'USER' AND (balance < 0 OR held_amount < 0 OR held_amount > balance)`,
		"I-4 held <> sum(HELD holds)": `
			SELECT count(*) FROM accounts a
			WHERE a.held_amount <> COALESCE((
				SELECT SUM(h.hold_amount) FROM holds h
				WHERE h.account_id = a.id AND h.status = 'HELD'), 0)`,
	}
	for name, query := range checks {
		var bad int
		if err := pool.QueryRow(ctx, query).Scan(&bad); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if bad != 0 {
			t.Errorf("%s violated by %d rows", name, bad)
		}
	}
}

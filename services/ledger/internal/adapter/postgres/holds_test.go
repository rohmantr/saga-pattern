package postgres_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rohmantr/saga-pattern/pkg/money"
	"github.com/rohmantr/saga-pattern/pkg/testdb"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/adapter/postgres"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/app"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/domain"
	"github.com/rohmantr/saga-pattern/services/ledger/migrations"
)

func TestHoldCaptureWithFee(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	svc := app.New(postgres.New(pool), time.Minute)
	sender := mustCreateAccount(t, svc)
	receiver := mustCreateAccount(t, svc)
	topUp(t, svc, sender.ID, 10_000)

	transferID := newID(t)
	hold, err := svc.Hold(ctx, app.HoldInput{
		TransferID: transferID,
		SenderID:   sender.ID,
		ReceiverID: receiver.ID,
		Amount:     5_000,
		Fee:        100,
	})
	if err != nil {
		t.Fatalf("hold: %v", err)
	}
	if hold.Status != domain.HoldStatusHeld || hold.Total() != 5_100 {
		t.Errorf("hold = %s/%d, want HELD/5100", hold.Status, hold.Total())
	}
	wantHeld(t, pool, sender.ID, 5_100)
	wantBalance(t, pool, sender.ID, 10_000)

	txn, err := svc.Capture(ctx, transferID, receiver.ID)
	if err != nil {
		t.Fatalf("capture: %v", err)
	}
	if txn.Kind != domain.KindTransfer || len(txn.Entries) != 3 {
		t.Fatalf("transaction = %s with %d entries, want TRANSFER with 3", txn.Kind, len(txn.Entries))
	}
	wantEntry(t, txn.Entries, sender.ID, domain.Debit, 5_100, domain.RolePrincipal)
	wantEntry(t, txn.Entries, receiver.ID, domain.Credit, 5_000, domain.RolePrincipal)
	wantEntry(t, txn.Entries, domain.FeeRevenueID, domain.Credit, 100, domain.RoleFee)

	wantBalance(t, pool, sender.ID, 4_900)
	wantHeld(t, pool, sender.ID, 0)
	wantBalance(t, pool, receiver.ID, 5_000)
	wantBalance(t, pool, domain.FeeRevenueID, 100)
	wantHoldStatus(t, pool, transferID, domain.HoldStatusCaptured)

	// Replaying capture returns the same transaction and moves nothing.
	replay, err := svc.Capture(ctx, transferID, receiver.ID)
	if err != nil {
		t.Fatalf("capture replay: %v", err)
	}
	if replay.ID != txn.ID {
		t.Errorf("replay transaction = %s, want %s", replay.ID, txn.ID)
	}
	wantBalance(t, pool, sender.ID, 4_900)
	wantBalance(t, pool, receiver.ID, 5_000)
}

func TestHoldCaptureWithoutFee(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	svc := app.New(postgres.New(pool), time.Minute)
	sender := mustCreateAccount(t, svc)
	receiver := mustCreateAccount(t, svc)
	topUp(t, svc, sender.ID, 1_000)

	transferID := newID(t)
	if _, err := svc.Hold(ctx, app.HoldInput{TransferID: transferID, SenderID: sender.ID, ReceiverID: receiver.ID, Amount: 400}); err != nil {
		t.Fatalf("hold: %v", err)
	}
	txn, err := svc.Capture(ctx, transferID, receiver.ID)
	if err != nil {
		t.Fatalf("capture: %v", err)
	}
	if len(txn.Entries) != 2 {
		t.Fatalf("entries = %d, want 2", len(txn.Entries))
	}
	wantBalance(t, pool, sender.ID, 600)
	wantHeld(t, pool, sender.ID, 0)
	wantBalance(t, pool, receiver.ID, 400)
	wantBalance(t, pool, domain.FeeRevenueID, 0)
}

func TestHoldInsufficientFundsLeavesStateIntact(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	svc := app.New(postgres.New(pool), time.Minute)
	sender := mustCreateAccount(t, svc)
	receiver := mustCreateAccount(t, svc)
	topUp(t, svc, sender.ID, 100)

	_, err := svc.Hold(ctx, app.HoldInput{TransferID: newID(t), SenderID: sender.ID, ReceiverID: receiver.ID, Amount: 101})
	if !errors.Is(err, domain.ErrInsufficientFunds) {
		t.Fatalf("err = %v, want ErrInsufficientFunds", err)
	}
	wantBalance(t, pool, sender.ID, 100)
	wantHeld(t, pool, sender.ID, 0)
	if n := countRows(t, pool, "holds"); n != 0 {
		t.Errorf("holds = %d, want 0", n)
	}
}

func TestHoldIdempotent(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	svc := app.New(postgres.New(pool), time.Minute)
	sender := mustCreateAccount(t, svc)
	receiver := mustCreateAccount(t, svc)
	topUp(t, svc, sender.ID, 10_000)

	in := app.HoldInput{TransferID: newID(t), SenderID: sender.ID, ReceiverID: receiver.ID, Amount: 1_000, Fee: 50}
	first, err := svc.Hold(ctx, in)
	if err != nil {
		t.Fatalf("hold: %v", err)
	}
	second, err := svc.Hold(ctx, in)
	if err != nil {
		t.Fatalf("hold replay: %v", err)
	}
	if first.ID != second.ID {
		t.Errorf("replay hold = %s, want %s", second.ID, first.ID)
	}
	wantHeld(t, pool, sender.ID, 1_050)
	if n := countRows(t, pool, "holds"); n != 1 {
		t.Errorf("holds = %d, want 1", n)
	}
}

func TestHoldConcurrentSameTransfer(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	svc := app.New(postgres.New(pool), time.Minute)
	sender := mustCreateAccount(t, svc)
	receiver := mustCreateAccount(t, svc)
	topUp(t, svc, sender.ID, 10_000)

	in := app.HoldInput{TransferID: newID(t), SenderID: sender.ID, ReceiverID: receiver.ID, Amount: 1_000}
	const workers = 6
	ids := make([]uuid.UUID, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h, err := svc.Hold(ctx, in)
			ids[i], errs[i] = h.ID, err
		}()
	}
	wg.Wait()

	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("worker %d: %v", i, errs[i])
		}
		if ids[i] != ids[0] {
			t.Errorf("worker %d hold = %s, want %s", i, ids[i], ids[0])
		}
	}
	wantHeld(t, pool, sender.ID, 1_000)
}

func TestReleaseAndCaptureStateRules(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	svc := app.New(postgres.New(pool), time.Minute)
	sender := mustCreateAccount(t, svc)
	receiver := mustCreateAccount(t, svc)
	topUp(t, svc, sender.ID, 1_000)

	released := newID(t)
	if _, err := svc.Hold(ctx, app.HoldInput{TransferID: released, SenderID: sender.ID, ReceiverID: receiver.ID, Amount: 300}); err != nil {
		t.Fatalf("hold: %v", err)
	}
	if _, err := svc.Release(ctx, released); err != nil {
		t.Fatalf("release: %v", err)
	}
	wantHeld(t, pool, sender.ID, 0)
	wantHoldStatus(t, pool, released, domain.HoldStatusReleased)
	if n := countRows(t, pool, "ledger_entries"); n != 2 {
		t.Errorf("entries = %d, want 2 (top-up only); release writes none", n)
	}
	if _, err := svc.Release(ctx, released); err != nil {
		t.Fatalf("release replay: %v", err)
	}
	if _, err := svc.Capture(ctx, released, receiver.ID); !errors.Is(err, domain.ErrHoldReleased) {
		t.Fatalf("capture after release err = %v, want ErrHoldReleased", err)
	}

	captured := newID(t)
	if _, err := svc.Hold(ctx, app.HoldInput{TransferID: captured, SenderID: sender.ID, ReceiverID: receiver.ID, Amount: 100}); err != nil {
		t.Fatalf("hold: %v", err)
	}
	if _, err := svc.Capture(ctx, captured, receiver.ID); err != nil {
		t.Fatalf("capture: %v", err)
	}
	if _, err := svc.Release(ctx, captured); !errors.Is(err, domain.ErrHoldCaptured) {
		t.Fatalf("release after capture err = %v, want ErrHoldCaptured", err)
	}
}

func TestHeldMatchesHeldHolds(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	svc := app.New(postgres.New(pool), time.Minute)
	sender := mustCreateAccount(t, svc)
	receiver := mustCreateAccount(t, svc)
	topUp(t, svc, sender.ID, 1_000_000)

	//nolint:gosec // deterministic test data, not security-sensitive
	rng := rand.New(rand.NewPCG(7, 11))
	for range 30 {
		id := newID(t)
		amount := money.Amount(1 + rng.IntN(5_000))
		if _, err := svc.Hold(ctx, app.HoldInput{TransferID: id, SenderID: sender.ID, ReceiverID: receiver.ID, Amount: amount}); err != nil {
			t.Fatalf("hold: %v", err)
		}
		switch rng.IntN(3) {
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

	var held int64
	if err := pool.QueryRow(ctx, "SELECT held_amount FROM accounts WHERE id = $1", sender.ID).Scan(&held); err != nil {
		t.Fatalf("held_amount: %v", err)
	}
	var open int64
	if err := pool.QueryRow(ctx, "SELECT COALESCE(SUM(hold_amount), 0) FROM holds WHERE status = 'HELD'").Scan(&open); err != nil {
		t.Fatalf("sum holds: %v", err)
	}
	if held != open {
		t.Errorf("held_amount = %d, sum HELD holds = %d (I-4)", held, open)
	}
}

func wantHeld(t *testing.T, pool *pgxpool.Pool, accountID uuid.UUID, want money.Amount) {
	t.Helper()
	var got int64
	if err := pool.QueryRow(context.Background(), "SELECT held_amount FROM accounts WHERE id = $1", accountID).Scan(&got); err != nil {
		t.Fatalf("held_amount: %v", err)
	}
	if got != int64(want) {
		t.Errorf("held_amount = %d, want %d", got, want)
	}
}

func wantHoldStatus(t *testing.T, pool *pgxpool.Pool, transferID uuid.UUID, want domain.HoldStatus) {
	t.Helper()
	var got string
	if err := pool.QueryRow(context.Background(), "SELECT status FROM holds WHERE transfer_id = $1", transferID).Scan(&got); err != nil {
		t.Fatalf("hold status: %v", err)
	}
	if got != string(want) {
		t.Errorf("hold status = %s, want %s", got, want)
	}
}

func wantEntry(t *testing.T, entries []domain.Entry, accountID uuid.UUID, dir domain.Direction, amount money.Amount, role domain.EntryRole) {
	t.Helper()
	for _, e := range entries {
		if e.AccountID == accountID && e.Direction == dir && e.Amount == amount && e.Role == role {
			return
		}
	}
	t.Errorf("missing entry %s/%s/%d/%s in %+v", accountID, dir, amount, role, entries)
}

func topUp(t tb, svc *app.Service, accountID uuid.UUID, amount money.Amount) domain.Transaction {
	t.Helper()
	txn, err := svc.TopUp(context.Background(), newID(t), accountID, amount)
	if err != nil {
		t.Fatalf("top-up: %v", err)
	}
	return txn
}

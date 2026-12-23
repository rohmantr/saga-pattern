package postgres_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/rohmantr/saga-pattern/pkg/testdb"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/adapter/postgres"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/app"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/domain"
	"github.com/rohmantr/saga-pattern/services/ledger/migrations"
)

func TestCreateAccountIdempotent(t *testing.T) {
	ctx := context.Background()
	svc := app.New(postgres.New(testdb.Pool(t, migrations.Up)), time.Minute)
	owner := newID(t)

	first, err := svc.CreateAccount(ctx, owner)
	if err != nil {
		t.Fatalf("first create: %v", err)
	}
	second, err := svc.CreateAccount(ctx, owner)
	if err != nil {
		t.Fatalf("second create: %v", err)
	}
	if first.ID != second.ID {
		t.Errorf("second create returned %s, want %s", second.ID, first.ID)
	}
	if first.Type != domain.AccountTypeUser || first.Currency != domain.CurrencyIDR {
		t.Errorf("account = %s/%s, want USER/IDR", first.Type, first.Currency)
	}
	if first.Balance != 0 || first.HeldAmount != 0 {
		t.Errorf("new account balance/held = %d/%d, want 0/0", first.Balance, first.HeldAmount)
	}
}

func TestCreateAccountConcurrent(t *testing.T) {
	ctx := context.Background()
	svc := app.New(postgres.New(testdb.Pool(t, migrations.Up)), time.Minute)
	owner := newID(t)

	const workers = 8
	ids := make([]uuid.UUID, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			acc, err := svc.CreateAccount(ctx, owner)
			ids[i], errs[i] = acc.ID, err
		}()
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("worker %d: %v", i, err)
		}
		if ids[i] != ids[0] {
			t.Errorf("worker %d got account %s, want %s", i, ids[i], ids[0])
		}
	}
}

func TestAccountConstraints(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	svc := app.New(postgres.New(pool), time.Minute)
	owner := newID(t)

	acc, err := svc.CreateAccount(ctx, owner)
	if err != nil {
		t.Fatalf("create account: %v", err)
	}

	_, err = pool.Exec(ctx, "UPDATE accounts SET balance = -1 WHERE id = $1", acc.ID)
	wantPgError(t, err, "23514", "")

	if _, err := pool.Exec(ctx, "UPDATE accounts SET balance = 100 WHERE id = $1", acc.ID); err != nil {
		t.Fatalf("set balance: %v", err)
	}
	_, err = pool.Exec(ctx, "UPDATE accounts SET held_amount = 101 WHERE id = $1", acc.ID)
	wantPgError(t, err, "23514", "")

	_, err = pool.Exec(ctx,
		"INSERT INTO accounts (id, owner_id, type, currency) VALUES ($1, $2, 'USER', 'IDR')",
		newID(t), owner)
	wantPgError(t, err, "23505", "uq_user_wallet")

	_, err = pool.Exec(ctx,
		"INSERT INTO accounts (id, owner_id, type, currency) VALUES ($1, $2, 'BANK_CLEARING', 'IDR')",
		newID(t), uuid.Nil)
	wantPgError(t, err, "23505", "uq_system_account_type")
}

func TestCreateAccountRejectsNilOwner(t *testing.T) {
	svc := app.New(postgres.New(testdb.Pool(t, migrations.Up)), time.Minute)
	if _, err := svc.CreateAccount(context.Background(), uuid.Nil); !errors.Is(err, domain.ErrInvalidOwner) {
		t.Fatalf("err = %v, want ErrInvalidOwner", err)
	}
}

func newID(t tb) uuid.UUID {
	t.Helper()
	id, err := domain.NewID()
	if err != nil {
		t.Fatalf("new id: %v", err)
	}
	return id
}

func wantPgError(t *testing.T, err error, code, constraint string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected postgres error %s, got nil", code)
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		t.Fatalf("err = %v, want *pgconn.PgError", err)
	}
	if pgErr.Code != code {
		t.Fatalf("code = %s, want %s (%v)", pgErr.Code, code, err)
	}
	if constraint != "" && pgErr.ConstraintName != constraint {
		t.Fatalf("constraint = %s, want %s", pgErr.ConstraintName, constraint)
	}
}

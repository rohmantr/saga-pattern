package postgres_test

import (
	"context"
	"strings"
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

func TestTopUp(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	svc := app.New(postgres.New(pool), time.Minute)
	acc := mustCreateAccount(t, svc)
	op := newID(t)

	out, err := svc.TopUp(ctx, op, acc.ID, 150_000)
	if err != nil {
		t.Fatalf("top-up: %v", err)
	}
	if out.Kind != domain.KindTopup || out.TransferID != op {
		t.Errorf("transaction = %s/%s, want TOPUP/%s", out.Kind, out.TransferID, op)
	}
	if len(out.Entries) != 2 {
		t.Fatalf("entries = %d, want 2", len(out.Entries))
	}
	for _, e := range out.Entries {
		if e.Role != domain.RoleTopup {
			t.Errorf("entry role = %s, want TOPUP", e.Role)
		}
	}
	wantBalance(t, pool, acc.ID, 150_000)
	wantBalance(t, pool, domain.BankClearingID, -150_000)

	replay, err := svc.TopUp(ctx, op, acc.ID, 150_000)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if replay.ID != out.ID {
		t.Errorf("replay transaction = %s, want %s", replay.ID, out.ID)
	}
	wantBalance(t, pool, acc.ID, 150_000)
	if n := countRows(t, pool, "ledger_transactions WHERE transfer_id = $1", op); n != 1 {
		t.Errorf("transactions for op = %d, want 1", n)
	}
}

func TestTopUpConcurrentSameOperation(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	svc := app.New(postgres.New(pool), time.Minute)
	acc := mustCreateAccount(t, svc)
	op := newID(t)

	const workers = 8
	ids := make([]uuid.UUID, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out, err := svc.TopUp(ctx, op, acc.ID, 1_000)
			ids[i], errs[i] = out.ID, err
		}()
	}
	wg.Wait()

	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("worker %d: %v", i, errs[i])
		}
		if ids[i] != ids[0] {
			t.Errorf("worker %d transaction = %s, want %s", i, ids[i], ids[0])
		}
	}
	wantBalance(t, pool, acc.ID, 1_000)
	if n := countRows(t, pool, "ledger_transactions WHERE transfer_id = $1", op); n != 1 {
		t.Errorf("transactions for op = %d, want 1", n)
	}
}

func TestLedgerAppendOnly(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	svc := app.New(postgres.New(pool), time.Minute)
	acc := mustCreateAccount(t, svc)
	if _, err := svc.TopUp(ctx, newID(t), acc.ID, 5_000); err != nil {
		t.Fatalf("top-up: %v", err)
	}

	for _, stmt := range []string{
		"UPDATE ledger_entries SET entry_amount = entry_amount + 1",
		"DELETE FROM ledger_entries",
		"UPDATE ledger_transactions SET kind = 'FEE'",
		"DELETE FROM ledger_transactions",
	} {
		_, err := pool.Exec(ctx, stmt)
		wantMutationRejected(t, err)
	}
}

func TestUnbalancedTransactionRejected(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	svc := app.New(postgres.New(pool), time.Minute)
	acc := mustCreateAccount(t, svc)

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	txID := newID(t)
	if _, err := tx.Exec(ctx, "INSERT INTO ledger_transactions (id, transfer_id, kind) VALUES ($1, $2, 'TOPUP')", txID, newID(t)); err != nil {
		t.Fatalf("insert transaction: %v", err)
	}
	if _, err := tx.Exec(ctx,
		"INSERT INTO ledger_entries (transaction_id, account_id, direction, entry_amount, entry_role, balance_after) VALUES ($1, $2, 'CREDIT', 100, 'TOPUP', 100)",
		txID, acc.ID); err != nil {
		t.Fatalf("insert entry: %v", err)
	}
	if err := tx.Commit(ctx); err == nil || !strings.Contains(err.Error(), "unbalanced transaction") {
		t.Fatalf("commit err = %v, want unbalanced transaction", err)
	}
}

func TestBalancesEqualEntries(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t, migrations.Up)
	svc := app.New(postgres.New(pool), time.Minute)

	accounts := []domain.Account{mustCreateAccount(t, svc), mustCreateAccount(t, svc), mustCreateAccount(t, svc)}
	for i := range 12 {
		acc := accounts[i%len(accounts)]
		if _, err := svc.TopUp(ctx, newID(t), acc.ID, money.Amount(1_000+i*137)); err != nil {
			t.Fatalf("top-up %d: %v", i, err)
		}
	}

	rows, err := pool.Query(ctx, `
		SELECT a.id, a.balance,
		       COALESCE(SUM(CASE e.direction WHEN 'CREDIT' THEN e.entry_amount ELSE -e.entry_amount END), 0)
		FROM accounts a LEFT JOIN ledger_entries e ON e.account_id = a.id
		GROUP BY a.id, a.balance`)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id uuid.UUID
		var balance, posted int64
		if err := rows.Scan(&id, &balance, &posted); err != nil {
			t.Fatalf("scan: %v", err)
		}
		if balance != posted {
			t.Errorf("account %s: balance = %d, sum(entries) = %d", id, balance, posted)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
}

type tb interface {
	Helper()
	Fatalf(string, ...any)
}

func mustCreateAccount(t tb, svc *app.Service) domain.Account {
	t.Helper()
	acc, err := svc.CreateAccount(context.Background(), newID(t))
	if err != nil {
		t.Fatalf("create account: %v", err)
	}
	return acc
}

func wantBalance(t *testing.T, pool *pgxpool.Pool, accountID uuid.UUID, want money.Amount) {
	t.Helper()
	var got int64
	if err := pool.QueryRow(context.Background(), "SELECT balance FROM accounts WHERE id = $1", accountID).Scan(&got); err != nil {
		t.Fatalf("balance: %v", err)
	}
	if got != int64(want) {
		t.Errorf("balance = %d, want %d", got, want)
	}
}

func countRows(t *testing.T, pool *pgxpool.Pool, from string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM "+from, args...).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	return n
}

func wantMutationRejected(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("mutation succeeded, want append-only rejection")
	}
	if !strings.Contains(err.Error(), "append-only") {
		t.Fatalf("err = %v, want append-only", err)
	}
}

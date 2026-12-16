package httpapi_test

import (
	"context"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rohmantr/saga-pattern/services/ledger/internal/domain"
)

// TestQueryPerf measures the p95 of GET entries on 100k rows. Opt-in because it
// seeds and scans a full page depth; run with LEDGER_PERF=1.
func TestQueryPerf(t *testing.T) {
	if os.Getenv("LEDGER_PERF") != "1" {
		t.Skip("set LEDGER_PERF=1 to run the 100k-entry query measurement")
	}
	h := newHarness(t, "dev")
	acc := mustAccount(t, h.svc)
	seedEntries(t, h.pool, acc.ID, 100_000)

	const requests = 100
	durations := make([]time.Duration, 0, requests)
	cursor := ""
	for range requests {
		path := "/v1/accounts/" + acc.ID.String() + "/entries?limit=50"
		if cursor != "" {
			path += "&cursor=" + cursor
		}
		start := time.Now()
		status, body := h.get(t, path, acc.OwnerID)
		durations = append(durations, time.Since(start))
		if status != 200 {
			t.Fatalf("status = %d (%s)", status, body)
		}
		cursor = decodeEntries(t, body).NextCursor
		if cursor == "" {
			break
		}
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	p95 := durations[len(durations)*95/100]
	t.Logf("entries p95 = %s over %d requests (limit 50, 100k rows)", p95, len(durations))
	if p95 >= 50*time.Millisecond {
		t.Errorf("p95 = %s, want < 50ms", p95)
	}
}

// seedEntries inserts balanced fixtures with triggers off; reads never rely on
// the balance cache, and the account balance is set to match the credits.
func seedEntries(t *testing.T, pool *pgxpool.Pool, accountID uuid.UUID, total int) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin seed: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "SET LOCAL session_replication_role = replica"); err != nil {
		t.Fatalf("disable triggers: %v", err)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO ledger_transactions (id, transfer_id, kind)
		 SELECT uuidv7(), uuidv7(), 'TOPUP' FROM generate_series(1, $1)`, total/2); err != nil {
		t.Fatalf("seed transactions: %v", err)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO ledger_entries (transaction_id, account_id, direction, entry_amount, entry_role, balance_after)
		 SELECT id, $1, 'CREDIT', 1, 'TOPUP', 1 FROM ledger_transactions`, accountID); err != nil {
		t.Fatalf("seed credits: %v", err)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO ledger_entries (transaction_id, account_id, direction, entry_amount, entry_role, balance_after)
		 SELECT id, $1, 'DEBIT', 1, 'TOPUP', -1 FROM ledger_transactions`, domain.BankClearingID); err != nil {
		t.Fatalf("seed debits: %v", err)
	}
	if _, err := tx.Exec(ctx, "UPDATE accounts SET balance = $2 WHERE id = $1", accountID, total/2); err != nil {
		t.Fatalf("seed balance: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit seed: %v", err)
	}
}

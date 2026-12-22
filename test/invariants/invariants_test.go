//go:build invariants

// Package invariants is the T-15 invariant harness (BND-027).
//
// It runs real service processes over Postgres and NATS testcontainers, fires
// INVARIANTS_TRANSFERS random transfers with failures injected deterministically
// from INVARIANTS_SEED, then asserts the external invariants:
//
//   - total system money is unchanged,
//   - a full `ledgerd recon --full` reports zero mismatches on every check,
//   - no transfer is still non-terminal after quiescence.
//
// The build tag keeps `go test ./...` fast. Run it with:
//
//	make invariants                 # CI-sized run (200 transfers, seed 42)
//	make invariants-full            # local 10k run, the AC gate
package invariants_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/testdb"
	ledgermigrations "github.com/rohmantr/saga-pattern/services/ledger/migrations"
	notificationmigrations "github.com/rohmantr/saga-pattern/services/notification/migrations"
	riskmigrations "github.com/rohmantr/saga-pattern/services/risk/migrations"
	transfermigrations "github.com/rohmantr/saga-pattern/services/transfer/migrations"
)

const (
	bankClearingID   = "0193c000-0000-7000-8000-000000000001"
	accounts         = 5
	initialBalance   = 1_000_000
	defaultTransfers = 200
	defaultSeed      = 42
	batchSize        = 25
)

// checkNames are the seven invariant checks the recon subcommand prints.
var checkNames = []string{
	"global_balance",
	"account_balance",
	"hold_sum",
	"hold_bounds",
	"completed_without_tx",
	"failed_with_tx",
	"total_balance",
}

type proc struct {
	addr string
	env  map[string]string
	pkg  string
	cmd  *exec.Cmd
}

func (p *proc) restart(t *testing.T, ctx context.Context) {
	t.Helper()
	killProcessGroup(t, p.cmd)
	// env carries the original HTTP_ADDR, so the process comes back on the
	// same address and the in-flight requests still reach it.
	p.cmd = startProcess(t, ctx, repoRoot(t), p.pkg, p.env).cmd
}

type planItem struct {
	sender, receiver int
	owner            uuid.UUID
	amount           int64
	delay            time.Duration
	duplicate        bool
}

func TestInvariants(t *testing.T) {
	transfers := envInt(t, "INVARIANTS_TRANSFERS", defaultTransfers)
	seed := int64(envInt(t, "INVARIANTS_SEED", defaultSeed))
	started := time.Now()

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Second)
	defer cancel()

	ledgerPool, ledgerDSN := migratedDB(t, ledgermigrations.Up)
	transferPool, transferDSN := migratedDB(t, transfermigrations.Up)
	_, riskDSN := migratedDB(t, riskmigrations.Up)
	_, notificationDSN := migratedDB(t, notificationmigrations.Up)
	natsURL := testdb.NATS(t)

	accountIDs, ownerIDs := seedAccounts(t, ctx, ledgerPool)
	moneyBefore := totalSystemMoney(t, ctx, ledgerPool)

	ledger := startProcess(t, ctx, repoRoot(t), "./services/ledger/cmd/ledgerd", map[string]string{
		"DATABASE_URL": ledgerDSN, "TRANSFER_DATABASE_URL": transferDSN,
		"APP_ENV": "dev", "NATS_URL": natsURL,
		"OUTBOX_POLL_INTERVAL": "20ms", "RECONCILE_INTERVAL": "5s",
	})
	transfer := startProcess(t, ctx, repoRoot(t), "./services/transfer/cmd/transferd", map[string]string{
		"DATABASE_URL": transferDSN, "APP_ENV": "dev", "NATS_URL": natsURL,
		"OUTBOX_POLL_INTERVAL": "20ms", "TRANSFER_DEADLINE": "10s",
		"TIMEOUT_SCAN_INTERVAL": "500ms",
	})
	risk := startProcess(t, ctx, repoRoot(t), "./services/risk/cmd/riskd", map[string]string{
		"DATABASE_URL": riskDSN, "APP_ENV": "dev", "NATS_URL": natsURL,
		"OUTBOX_POLL_INTERVAL": "20ms",
	})
	_ = startProcess(t, ctx, repoRoot(t), "./services/notification/cmd/notificationd", map[string]string{
		"DATABASE_URL": notificationDSN, "APP_ENV": "dev", "NATS_URL": natsURL,
		"NOTIFICATION_SCAN_INTERVAL": "50ms",
	})

	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatalf("nats connect: %v", err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}

	// The whole plan is generated serially, so a given seed always yields the
	// same transfers, delays, duplicates and restarts.
	rng := rand.New(rand.NewSource(seed))
	items := make([]planItem, transfers)
	for i := range items {
		sender := rng.Intn(accounts)
		receiver := rng.Intn(accounts)
		for receiver == sender {
			receiver = rng.Intn(accounts)
		}
		amount := int64(5_000)
		switch r := rng.Float64(); {
		case r < 0.10:
			amount = 2_000_000 // exceeds the sender balance: insufficient funds
		case r < 0.30:
			amount = 100_000
		}
		items[i] = planItem{
			sender: sender, receiver: receiver, owner: ownerIDs[sender],
			amount: amount, delay: time.Duration(rng.Intn(200)) * time.Millisecond,
			duplicate: rng.Float64() < 0.05,
		}
	}

	// Each service restarts once at a seeded point before dispatching continues:
	// a fixed seed must always exercise all three restart paths.
	services := []*proc{ledger, transfer, risk}
	restartAt := map[int]int{}
	for i := range services {
		restartAt[rng.Intn(len(items))] = i
	}
	batchOf := func(i int) int { return i / batchSize }
	restarts := map[string]int{}
	var ids []uuid.UUID
	for start := 0; start < len(items); start += batchSize {
		end := min(start+batchSize, len(items))
		batchIDs := dispatchBatch(t, ctx, js, transferPool, transfer.addr, items[start:end], accountIDs)
		ids = append(ids, batchIDs...)

		for point, svc := range restartAt {
			if batchOf(point) != batchOf(start) {
				continue
			}
			target := services[svc]
			t.Logf("restarting %s after transfer %d", target.pkg, point)
			target.restart(t, ctx)
			restarts[target.pkg]++
		}
	}

	duplicates := 0
	for _, item := range items {
		if item.duplicate {
			duplicates++
		}
	}
	insufficient := 0
	for _, item := range items {
		if item.amount == 2_000_000 {
			insufficient++
		}
	}
	t.Logf("dispatched %d transfers, restarts=%v, duplicates=%d, insufficient_funds=%d", len(ids), restarts, duplicates, insufficient)

	waitQuiescent(t, ctx, transferPool)
	waitOutboxDrained(t, ctx, transferPool)

	moneyAfter := totalSystemMoney(t, ctx, ledgerPool)
	if moneyAfter != moneyBefore {
		t.Errorf("total money changed: before=%d after=%d delta=%d", moneyBefore, moneyAfter, moneyAfter-moneyBefore)
	} else {
		t.Logf("total money conserved: %d", moneyBefore)
	}

	assertFullReconciliation(t, ctx, ledgerDSN, transferDSN)
	assertTerminal(t, ctx, transferPool)

	t.Logf("RESULT seed=%d transfers=%d restarts=%v duration=%s", seed, transfers, restarts, time.Since(started).Round(time.Second))
}

func envInt(t *testing.T, key string, def int) int {
	t.Helper()
	raw := os.Getenv(key)
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		t.Fatalf("%s=%q, want a positive integer", key, raw)
	}
	return n
}

func migratedDB(t *testing.T, up func(string) error) (*pgxpool.Pool, string) {
	t.Helper()
	pool, dsn := testdb.Schema(t)
	if err := up(dsn); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return pool, dsn
}

func seedAccounts(t *testing.T, ctx context.Context, pool *pgxpool.Pool) ([]uuid.UUID, []uuid.UUID) {
	t.Helper()
	ids := make([]uuid.UUID, accounts)
	owners := make([]uuid.UUID, accounts)
	for i := range ids {
		ids[i] = uuid.Must(uuid.NewV7())
		owners[i] = uuid.Must(uuid.NewV7())
		if _, err := pool.Exec(ctx, `
			INSERT INTO accounts (id, owner_id, type, currency, status)
			VALUES ($1, $2, 'USER', 'IDR', 'ACTIVE')`, ids[i], owners[i]); err != nil {
			t.Fatalf("seed account: %v", err)
		}
		opID := uuid.Must(uuid.NewV7())
		if _, err := pool.Exec(ctx, `INSERT INTO ledger_transactions (id, transfer_id, kind) VALUES ($1, $1, 'TOPUP')`, opID); err != nil {
			t.Fatalf("seed transaction: %v", err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO ledger_entries (transaction_id, account_id, direction, entry_amount, entry_role, balance_after)
			VALUES ($1, $2, 'DEBIT', $4, 'TOPUP', (-1 * $4::bigint)), ($1, $3, 'CREDIT', $4, 'TOPUP', $4)`,
			opID, bankClearingID, ids[i], initialBalance); err != nil {
			t.Fatalf("seed entries: %v", err)
		}
		if _, err := pool.Exec(ctx, `UPDATE accounts SET balance = balance - $2 WHERE id = $1`, bankClearingID, initialBalance); err != nil {
			t.Fatalf("debit clearing: %v", err)
		}
		if _, err := pool.Exec(ctx, `UPDATE accounts SET balance = balance + $2 WHERE id = $1`, ids[i], initialBalance); err != nil {
			t.Fatalf("credit account: %v", err)
		}
	}
	return ids, owners
}

// totalSystemMoney is the sum of every user balance: transfers move it, only a
// top-up or a leak into a system account changes it.
func totalSystemMoney(t *testing.T, ctx context.Context, pool *pgxpool.Pool) int64 {
	t.Helper()
	var total int64
	if err := pool.QueryRow(ctx, "SELECT COALESCE(SUM(balance), 0) FROM accounts WHERE type = 'USER'").Scan(&total); err != nil {
		t.Fatalf("total money: %v", err)
	}
	return total
}

// dispatchBatch posts one batch concurrently and returns the created transfers.
// Seeded duplicates are republished here, once the transfer row exists.
func dispatchBatch(t *testing.T, ctx context.Context, js jetstream.JetStream, pool *pgxpool.Pool, addr string, items []planItem, accounts []uuid.UUID) []uuid.UUID {
	t.Helper()
	type result struct {
		id   uuid.UUID
		item planItem
		err  error
	}
	results := make(chan result, len(items))
	for _, item := range items {
		go func(it planItem) {
			time.Sleep(it.delay)
			id, err := createTransfer(ctx, addr, accounts[it.sender], accounts[it.receiver], it.owner, it.amount)
			results <- result{id: id, item: it, err: err}
		}(item)
	}
	ids := make([]uuid.UUID, 0, len(items))
	for range items {
		r := <-results
		// Insufficient-funds transfers still return 202; a transport error here
		// means the process was restarted mid-request, which the harness tolerates.
		if r.err != nil {
			t.Logf("transfer request: %v", r.err)
			continue
		}
		ids = append(ids, r.id)
		if r.item.duplicate {
			injectDuplicate(t, ctx, js, pool, r.id)
		}
	}
	return ids
}

func createTransfer(ctx context.Context, addr string, sender, receiver, owner uuid.UUID, amount int64) (uuid.UUID, error) {
	body := fmt.Sprintf(`{"sender_account_id":%q,"receiver_account_id":%q,"amount":%q,"currency":"IDR"}`,
		sender.String(), receiver.String(), strconv.FormatInt(amount, 10))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/v1/transfers", bytes.NewBufferString(body))
	if err != nil {
		return uuid.Nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", uuid.NewString())
	req.Header.Set("X-Dev-User-ID", owner.String())
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return uuid.Nil, err
	}
	defer func() { _ = res.Body.Close() }()
	raw, _ := io.ReadAll(res.Body)
	if res.StatusCode != http.StatusAccepted {
		return uuid.Nil, fmt.Errorf("create status %d: %s", res.StatusCode, raw)
	}
	var created struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &created); err != nil {
		return uuid.Nil, fmt.Errorf("decode: %w (%s)", err, raw)
	}
	return uuid.Parse(created.ID)
}

// injectDuplicate republishes one transfer's first outbox event byte for byte,
// with the same message id: the broker dedup window or the processed_events
// guard must turn it into a no-op.
func injectDuplicate(t *testing.T, ctx context.Context, js jetstream.JetStream, pool *pgxpool.Pool, transferID uuid.UUID) {
	t.Helper()
	var eventID uuid.UUID
	var subject string
	var payload []byte
	deadline := time.Now().Add(10 * time.Second)
	for {
		err := pool.QueryRow(ctx,
			"SELECT id, subject, payload FROM outbox WHERE aggregate_id = $1 ORDER BY created_at LIMIT 1", transferID).
			Scan(&eventID, &subject, &payload)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Logf("no outbox row for %s; duplicate skipped", transferID)
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := eventbus.PublishRaw(ctx, js, subject, eventID.String(), payload, nil); err != nil {
		t.Fatalf("duplicate %s: %v", subject, err)
	}
}

func waitQuiescent(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	deadline := time.Now().Add(120 * time.Second)
	last := ""
	for {
		var nonTerminal int
		if err := pool.QueryRow(ctx,
			"SELECT count(*) FROM transfers WHERE status NOT IN ('COMPLETED','FAILED')").Scan(&nonTerminal); err != nil {
			t.Fatalf("count non-terminal: %v", err)
		}
		if nonTerminal == 0 {
			return
		}
		last = fmt.Sprintf("%d transfers still non-terminal", nonTerminal)
		if time.Now().After(deadline) {
			t.Fatalf("not quiescent: %s", last)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func waitOutboxDrained(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		var pending int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM outbox WHERE published_at IS NULL").Scan(&pending); err != nil {
			t.Fatalf("outbox: %v", err)
		}
		if pending == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("outbox not drained: %d pending", pending)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// assertFullReconciliation uses the merged reconciliation job as the oracle.
func assertFullReconciliation(t *testing.T, ctx context.Context, ledgerDSN, transferDSN string) {
	t.Helper()
	cmd := exec.CommandContext(ctx, "go", "run", "./services/ledger/cmd/ledgerd", "recon", "--full")
	cmd.Dir = repoRoot(t)
	cmd.Env = append(os.Environ(), "GOWORK=off",
		"DATABASE_URL="+ledgerDSN, "TRANSFER_DATABASE_URL="+transferDSN)
	raw, err := cmd.CombinedOutput()
	t.Logf("ledgerd recon --full:\n%s", raw)
	if err != nil {
		t.Fatalf("recon --full failed: %v", err)
	}
	got := map[string]int64{}
	for _, line := range bytes.Split(raw, []byte("\n")) {
		if k, v, ok := bytes.Cut(line, []byte("=")); ok {
			n, err := strconv.ParseInt(string(v), 10, 64)
			if err == nil {
				got[string(k)] = n
			}
		}
	}
	for _, check := range checkNames {
		if n, ok := got[check]; !ok {
			t.Errorf("recon did not report check %s", check)
		} else if n != 0 {
			t.Errorf("%s = %d, want 0", check, n)
		}
	}
	if n := got["dangling_transfer"]; n != 0 {
		t.Errorf("dangling_transfer = %d, want 0 after quiescence", n)
	}
}

func assertTerminal(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	var nonTerminal int
	if err := pool.QueryRow(ctx,
		"SELECT count(*) FROM transfers WHERE status NOT IN ('COMPLETED','FAILED') AND deadline_at < now()").Scan(&nonTerminal); err != nil {
		t.Fatalf("count non-terminal past deadline: %v", err)
	}
	if nonTerminal != 0 {
		t.Errorf("%d transfers non-terminal past deadline", nonTerminal)
	}
}

func startProcess(t *testing.T, ctx context.Context, dir, pkg string, env map[string]string) *proc {
	t.Helper()
	addr := env["HTTP_ADDR"]
	if addr == "" {
		addr = freeAddr(t)
		env["HTTP_ADDR"] = addr
	}
	cmd := startService(t, ctx, dir, pkg, env)
	waitHealthy(t, ctx, "http://"+addr+"/healthz")
	return &proc{addr: addr, env: env, pkg: pkg, cmd: cmd}
}

func startService(t *testing.T, ctx context.Context, dir, pkg string, env map[string]string) *exec.Cmd {
	t.Helper()
	// #nosec G204 -- pkg is a fixed test constant, not caller input.
	cmd := exec.CommandContext(ctx, "go", "run", pkg)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off")
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", pkg, err)
	}
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			_, _ = cmd.Process.Wait()
		}
	})
	return cmd
}

func killProcessGroup(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	if cmd.Process == nil {
		return
	}
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	_, _ = cmd.Process.Wait()
}

func waitHealthy(t *testing.T, ctx context.Context, url string) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for {
		if ctx.Err() != nil {
			t.Fatalf("health %s: %v", url, ctx.Err())
		}
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		res, err := http.DefaultClient.Do(req)
		if err == nil {
			_ = res.Body.Close()
			if res.StatusCode == http.StatusOK {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("service at %s did not become healthy", url)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found")
		}
		dir = parent
	}
}

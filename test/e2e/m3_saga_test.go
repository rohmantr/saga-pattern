package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rohmantr/saga-pattern/pkg/testdb"
	ledgermigrations "github.com/rohmantr/saga-pattern/services/ledger/migrations"
	riskmigrations "github.com/rohmantr/saga-pattern/services/risk/migrations"
	transfermigrations "github.com/rohmantr/saga-pattern/services/transfer/migrations"
)

const bankClearingID = "0193c000-0000-7000-8000-000000000001"

// T-01: happy path end-to-end through the real transferd and ledgerd processes.
func TestHappyPathT01(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e starts services and containers")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	ledgerPool, ledgerDSN := testdb.Schema(t)
	if err := ledgermigrations.Up(ledgerDSN); err != nil {
		t.Fatalf("ledger migrate: %v", err)
	}
	transferPool, transferDSN := testdb.Schema(t)
	if err := transfermigrations.Up(transferDSN); err != nil {
		t.Fatalf("transfer migrate: %v", err)
	}
	riskPool, riskDSN := testdb.Schema(t)
	if err := riskmigrations.Up(riskDSN); err != nil {
		t.Fatalf("risk migrate: %v", err)
	}
	natsURL := testdb.NATS(t)

	senderID, receiverID, senderOwner := seedLedger(t, ctx, ledgerPool, 100_000)

	ledgerAddr := freeAddr(t)
	transferAddr := freeAddr(t)
	riskAddr := freeAddr(t)
	root := repoRoot(t)

	ledgerProc := startService(t, ctx, root, "./services/ledger/cmd/ledgerd", map[string]string{
		"DATABASE_URL": ledgerDSN,
		"HTTP_ADDR":    ledgerAddr,
		"APP_ENV":      "dev",
		"NATS_URL":     natsURL,
	})
	transferProc := startService(t, ctx, root, "./services/transfer/cmd/transferd", map[string]string{
		"DATABASE_URL":         transferDSN,
		"HTTP_ADDR":            transferAddr,
		"APP_ENV":              "dev",
		"NATS_URL":             natsURL,
		"TRANSFER_DEADLINE":    "30s",
		"OUTBOX_POLL_INTERVAL": "50ms",
		"OUTBOX_BATCH_SIZE":    "50",
	})
	_ = ledgerProc
	_ = transferProc

	riskProc := startService(t, ctx, root, "./services/risk/cmd/riskd", map[string]string{
		"DATABASE_URL":         riskDSN,
		"HTTP_ADDR":            riskAddr,
		"APP_ENV":              "dev",
		"NATS_URL":             natsURL,
		"OUTBOX_POLL_INTERVAL": "50ms",
		"OUTBOX_BATCH_SIZE":    "50",
	})
	_ = riskProc

	waitHealthy(t, ctx, "http://"+ledgerAddr+"/healthz")
	waitHealthy(t, ctx, "http://"+transferAddr+"/healthz")
	waitHealthy(t, ctx, "http://"+riskAddr+"/healthz")

	body := fmt.Sprintf(`{"sender_account_id":%q,"receiver_account_id":%q,"amount":"10000","currency":"IDR"}`,
		senderID.String(), receiverID.String())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+transferAddr+"/v1/transfers", bytes.NewBufferString(body))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", uuid.NewString())
	req.Header.Set("X-Dev-User-ID", senderOwner.String())
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("create transfer: %v", err)
	}
	defer func() { _ = res.Body.Close() }()
	raw, _ := io.ReadAll(res.Body)
	if res.StatusCode != http.StatusAccepted {
		t.Fatalf("create status = %d (%s)", res.StatusCode, raw)
	}
	var created struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &created); err != nil {
		t.Fatalf("decode create: %v (%s)", err, raw)
	}
	transferID, err := uuid.Parse(created.ID)
	if err != nil {
		t.Fatalf("transfer id: %v", err)
	}

	status := waitTransferStatus(t, ctx, transferAddr, senderOwner, transferID, "COMPLETED")
	if status != "COMPLETED" {
		t.Fatalf("final status = %s, want COMPLETED", status)
	}

	wantBalance(t, ctx, ledgerPool, senderID, 90_000)
	wantBalance(t, ctx, ledgerPool, receiverID, 10_000)
	var entries int
	if err := ledgerPool.QueryRow(ctx, `SELECT count(*) FROM ledger_entries e JOIN ledger_transactions t ON t.id = e.transaction_id WHERE t.transfer_id = $1 AND t.kind = 'TRANSFER'`, transferID).Scan(&entries); err != nil {
		t.Fatalf("count entries: %v", err)
	}
	if entries != 2 {
		t.Errorf("transfer entries = %d, want 2", entries)
	}
	var statusRows int
	if err := transferPool.QueryRow(ctx, `SELECT count(*) FROM transfer_status_history WHERE transfer_id = $1`, transferID).Scan(&statusRows); err != nil {
		t.Fatalf("count history: %v", err)
	}
	if statusRows != 4 {
		t.Errorf("status history rows = %d, want 4 (null->PENDING->RISK_APPROVED->FUNDS_HELD->COMPLETED)", statusRows)
	}

	var riskDecisions int
	if err := riskPool.QueryRow(ctx, `SELECT count(*) FROM risk_decisions WHERE transfer_id = $1 AND decision = 'APPROVED'`, transferID).Scan(&riskDecisions); err != nil {
		t.Fatalf("count risk decisions: %v", err)
	}
	if riskDecisions != 1 {
		t.Errorf("risk decisions = %d, want 1", riskDecisions)
	}
	if n := scrapeMetric(t, ctx, riskAddr, "payflow_risk_decisions_total"); n < 1 {
		t.Errorf("payflow_risk_decisions_total = %v, want >= 1", n)
	}
}

func seedLedger(t *testing.T, ctx context.Context, pool *pgxpool.Pool, amount int64) (uuid.UUID, uuid.UUID, uuid.UUID) {
	t.Helper()
	senderID := uuid.Must(uuid.NewV7())
	receiverID := uuid.Must(uuid.NewV7())
	senderOwner := uuid.Must(uuid.NewV7())
	receiverOwner := uuid.Must(uuid.NewV7())
	if _, err := pool.Exec(ctx, `
		INSERT INTO accounts (id, owner_id, type, currency, status)
		VALUES ($1, $2, 'USER', 'IDR', 'ACTIVE'), ($3, $4, 'USER', 'IDR', 'ACTIVE')`,
		senderID, senderOwner, receiverID, receiverOwner); err != nil {
		t.Fatalf("seed accounts: %v", err)
	}
	opID := uuid.Must(uuid.NewV7())
	if _, err := pool.Exec(ctx, `INSERT INTO ledger_transactions (id, transfer_id, kind) VALUES ($1, $1, 'TOPUP')`, opID); err != nil {
		t.Fatalf("seed transaction: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO ledger_entries (transaction_id, account_id, direction, entry_amount, entry_role, balance_after)
		VALUES ($1, $2, 'DEBIT', $4, 'TOPUP', (-1 * $4::bigint)), ($1, $3, 'CREDIT', $4, 'TOPUP', $4)`,
		opID, bankClearingID, senderID, amount); err != nil {
		t.Fatalf("seed entries: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE accounts SET balance = balance - $2 WHERE id = $1`, bankClearingID, amount); err != nil {
		t.Fatalf("debit clearing: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE accounts SET balance = balance + $2 WHERE id = $1`, senderID, amount); err != nil {
		t.Fatalf("credit sender: %v", err)
	}
	return senderID, receiverID, senderOwner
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

func waitTransferStatus(t *testing.T, ctx context.Context, addr string, owner, id uuid.UUID, want string) string {
	t.Helper()
	deadline := time.Now().Add(45 * time.Second)
	var last string
	for {
		if ctx.Err() != nil {
			t.Fatalf("wait status: %v", ctx.Err())
		}
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/v1/transfers/"+id.String(), nil)
		req.Header.Set("X-Dev-User-ID", owner.String())
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("get transfer: %v", err)
		}
		raw, _ := io.ReadAll(res.Body)
		_ = res.Body.Close()
		var tr struct {
			Status string `json:"status"`
		}
		if err := json.Unmarshal(raw, &tr); err != nil {
			t.Fatalf("decode transfer: %v (%s)", err, raw)
		}
		last = tr.Status
		if last == want {
			return last
		}
		if time.Now().After(deadline) {
			return last
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func wantBalance(t *testing.T, ctx context.Context, pool *pgxpool.Pool, accountID uuid.UUID, want int64) {
	t.Helper()
	var got int64
	if err := pool.QueryRow(ctx, `SELECT balance FROM accounts WHERE id = $1`, accountID).Scan(&got); err != nil {
		t.Fatalf("balance: %v", err)
	}
	if got != want {
		t.Errorf("balance %s = %d, want %d", accountID, got, want)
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

package security_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	ledgermigrations "github.com/rohmantr/saga-pattern/services/ledger/migrations"
	notificationmigrations "github.com/rohmantr/saga-pattern/services/notification/migrations"
	riskmigrations "github.com/rohmantr/saga-pattern/services/risk/migrations"
	transfermigrations "github.com/rohmantr/saga-pattern/services/transfer/migrations"
)

const (
	rolesSQL       = "../../deploy/postgres/init/02-roles.sql"
	sqlStateDenied = "42501"
)

var (
	clusterOnce sync.Once
	clusterDSN  string // postgres://testdb:testdb@host:port/postgres?sslmode=disable
	clusterHost string
	clusterPort string
	clusterErr  error
)

// cluster starts one Postgres container (if needed), creates the four service
// databases and applies each service's migrations plus the real roles SQL.
func cluster(t *testing.T) string {
	t.Helper()
	clusterOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		ctr, err := tcpostgres.Run(ctx, "postgres:19-alpine",
			tcpostgres.WithDatabase("postgres"),
			tcpostgres.WithUsername("testdb"),
			tcpostgres.WithPassword("testdb"),
			testcontainers.WithWaitStrategy(
				wait.ForLog("database system is ready to accept connections").
					WithOccurrence(2).
					WithStartupTimeout(60*time.Second),
			),
		)
		if err != nil {
			clusterErr = err
			return
		}
		clusterHost, err = ctr.Host(ctx)
		if err != nil {
			clusterErr = err
			return
		}
		port, err := ctr.MappedPort(ctx, "5432/tcp")
		if err != nil {
			clusterErr = err
			return
		}
		clusterPort = port.Port()
		admin, err := pgx.Connect(ctx, dsn("postgres"))
		if err != nil {
			clusterErr = err
			return
		}
		defer func() { _ = admin.Close(ctx) }()

		for _, db := range []string{"ledger", "transfer", "risk", "notification"} {
			if _, err := admin.Exec(ctx, "CREATE DATABASE "+db); err != nil {
				clusterErr = fmt.Errorf("create database %s: %w", db, err)
				return
			}
		}
		migrations := map[string]func(string) error{
			"ledger":       ledgermigrations.Up,
			"transfer":     transfermigrations.Up,
			"risk":         riskmigrations.Up,
			"notification": notificationmigrations.Up,
		}
		for db, up := range migrations {
			if err := up(dsn(db)); err != nil {
				clusterErr = fmt.Errorf("migrate %s: %w", db, err)
				return
			}
		}

		// Run the shipped file verbatim so the test proves the deployed grants.
		src, err := os.ReadFile(rolesSQL)
		if err != nil {
			clusterErr = err
			return
		}
		if err := ctr.CopyToContainer(ctx, src, "/tmp/roles.sql", 0o644); err != nil {
			clusterErr = fmt.Errorf("copy roles.sql: %w", err)
			return
		}
		code, out, err := ctr.Exec(ctx, []string{"psql", "-v", "ON_ERROR_STOP=1", "-U", "testdb", "-d", "postgres", "-f", "/tmp/roles.sql"})
		if err != nil || code != 0 {
			clusterErr = fmt.Errorf("psql roles.sql: exit %d err %v output %v", code, err, out)
			return
		}
		clusterDSN = dsn("postgres")
	})
	if clusterErr != nil {
		t.Fatalf("security cluster: %v", clusterErr)
	}
	return clusterDSN
}

func dsn(db string) string {
	return fmt.Sprintf("postgres://testdb:testdb@%s:%s/%s?sslmode=disable", clusterHost, clusterPort, db)
}

func roleDSN(t *testing.T, db, role string) string {
	t.Helper()
	cluster(t)
	src, err := os.ReadFile(rolesSQL)
	if err != nil {
		t.Fatalf("read roles.sql: %v", err)
	}
	pw := rolePassword(t, string(src), role)
	return fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=disable", role, pw, clusterHost, clusterPort, db)
}

func rolePassword(t *testing.T, src, role string) string {
	t.Helper()
	re := regexp.MustCompile(`CREATE ROLE ` + regexp.QuoteMeta(role) + ` LOGIN PASSWORD '([^']+)'`)
	m := re.FindStringSubmatch(src)
	if m == nil {
		t.Fatalf("roles.sql has no password for %s", role)
	}
	return m[1]
}

func connect(t *testing.T, dsn string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(context.Background(), dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func isDenied(t *testing.T, err error) bool {
	t.Helper()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	return pgErr.Code == sqlStateDenied
}

func wantDenied(t *testing.T, conn *pgx.Conn, sql string, args ...any) {
	t.Helper()
	_, err := conn.Exec(context.Background(), sql, args...)
	if !isDenied(t, err) {
		t.Fatalf("%s: err = %v, want SQLSTATE %s", sql, err, sqlStateDenied)
	}
}

func mustExec(t *testing.T, conn *pgx.Conn, sql string, args ...any) {
	t.Helper()
	if _, err := conn.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

const (
	accountA = "0193c000-0000-7000-8000-0000000000a1"
	accountB = "0193c000-0000-7000-8000-0000000000b1"
	txID     = "0193c000-0000-7000-8000-0000000000c1"
)

// T-13: the ledger role cannot UPDATE or DELETE ledger entries or transactions,
// while its legitimate INSERT/SELECT and the grants it does hold keep working.
func TestT13LedgerRoleCannotMutateLedger(t *testing.T) {
	cluster(t)
	owner := connect(t, dsn("ledger"))
	ctx := context.Background()
	mustExec(t, owner, "INSERT INTO accounts (id, owner_id, type) VALUES ($1, $2, 'USER'), ($3, $4, 'USER')",
		accountA, "00000000-0000-0000-0000-000000000001", accountB, "00000000-0000-0000-0000-000000000002")
	mustExec(t, owner, "INSERT INTO ledger_transactions (id, transfer_id, kind) VALUES ($1, $1, 'TRANSFER')", txID)

	svc := connect(t, roleDSN(t, "ledger", "ledger_svc"))

	// Writes the ledger role must keep: a balanced pair of entries.
	bf := pgx.Batch{}
	bf.Queue("INSERT INTO ledger_entries (transaction_id, account_id, direction, entry_amount, balance_after) VALUES ($1, $2, 'DEBIT', 500, 500)", txID, accountA)
	bf.Queue("INSERT INTO ledger_entries (transaction_id, account_id, direction, entry_amount, balance_after) VALUES ($1, $2, 'CREDIT', 500, 500)", txID, accountB)
	if err := svc.SendBatch(ctx, &bf).Close(); err != nil {
		t.Fatalf("legitimate entry insert: %v", err)
	}
	var entries int
	if err := svc.QueryRow(ctx, "SELECT count(*) FROM ledger_entries WHERE transaction_id = $1", txID).Scan(&entries); err != nil {
		t.Fatalf("legitimate select: %v", err)
	}
	if entries != 2 {
		t.Fatalf("entries = %d, want 2", entries)
	}
	mustExec(t, svc, "INSERT INTO processed_events (consumer, event_id) VALUES ('ledger-saga', $1)", txID)
	mustExec(t, svc, "UPDATE outbox SET published_at = now() WHERE id = $1", txID)

	// Mutation of append-only tables is denied at the grant level, not the trigger.
	wantDenied(t, svc, "UPDATE ledger_entries SET entry_amount = 1 WHERE transaction_id = $1", txID)
	wantDenied(t, svc, "DELETE FROM ledger_entries WHERE transaction_id = $1", txID)
	wantDenied(t, svc, "UPDATE ledger_transactions SET description = 'x' WHERE id = $1", txID)
	wantDenied(t, svc, "DELETE FROM ledger_transactions WHERE id = $1", txID)
	// No DELETE on outbox either; DDL is not granted.
	wantDenied(t, svc, "DELETE FROM outbox WHERE id = $1", txID)
	wantDenied(t, svc, "CREATE TABLE rogue (id int)")
	wantDenied(t, svc, "TRUNCATE ledger_entries")

	// Still able to read after the denied attempts.
	if err := svc.QueryRow(ctx, "SELECT count(*) FROM ledger_entries").Scan(&entries); err != nil {
		t.Fatalf("select after denials: %v", err)
	}
}

func TestOtherRolesLeastPrivilege(t *testing.T) {
	cluster(t)
	ownerTransfer := connect(t, dsn("transfer"))
	mustExec(t, ownerTransfer, "INSERT INTO transfers (id, user_id, sender_account_id, receiver_account_id, amount, deadline_at) VALUES ($1, $1, $2, $3, 100, now() + interval '1 hour')",
		txID, accountA, accountB)
	mustExec(t, ownerTransfer, "INSERT INTO outbox (id, aggregate_type, aggregate_id, subject, payload) VALUES ($1, 'transfer', $1, 'payflow.transfer.initiated.v1', '\\x00')", txID)

	transfer := connect(t, roleDSN(t, "transfer", "transfer_svc"))
	mustExec(t, transfer, "UPDATE transfers SET note = 'ok' WHERE id = $1", txID)
	mustExec(t, transfer, "INSERT INTO idempotency_keys (user_id, idem_key, request_hash) VALUES ($1, 'k', $2)", txID, strings.Repeat("x", 32))
	mustExec(t, transfer, "DELETE FROM idempotency_keys WHERE user_id = $1 AND idem_key = 'k'", txID)
	mustExec(t, transfer, "INSERT INTO processed_events (consumer, event_id) VALUES ('transfer-saga-risk', $1)", txID)
	wantDenied(t, transfer, "DELETE FROM processed_events WHERE consumer = 'transfer-saga-risk'")
	wantDenied(t, transfer, "DELETE FROM outbox WHERE id = $1", txID)
	wantDenied(t, transfer, "DELETE FROM transfers WHERE id = $1", txID)

	risk := connect(t, roleDSN(t, "risk", "risk_svc"))
	mustExec(t, risk, "SELECT count(*) FROM risk_rules")
	wantDenied(t, risk, "UPDATE risk_rules SET enabled = false")
	wantDenied(t, risk, "INSERT INTO risk_rules (code) VALUES ('x')")
	wantDenied(t, risk, "DELETE FROM outbox")

	notification := connect(t, roleDSN(t, "notification", "notification_svc"))
	mustExec(t, notification, "INSERT INTO notifications (id, event_id, event_type, transfer_id, sender_account_id, receiver_account_id) VALUES ($1, $1, 'transfer.completed', $1, $2, $3)", txID, accountA, accountB)
	mustExec(t, notification, "UPDATE notifications SET status = 'SENT' WHERE id = $1", txID)
	wantDenied(t, notification, "DELETE FROM notifications WHERE id = $1", txID)
	wantDenied(t, notification, "DELETE FROM outbox")
}

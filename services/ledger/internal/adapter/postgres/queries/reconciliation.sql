-- name: GlobalBalanceMismatches :one
SELECT count(*)::bigint FROM (
    SELECT transaction_id
    FROM ledger_entries
    GROUP BY transaction_id
    HAVING COALESCE(SUM(CASE direction WHEN 'DEBIT' THEN entry_amount ELSE -entry_amount END), 0) <> 0
) bad;

-- name: AccountBalanceMismatches :one
SELECT count(*)::bigint FROM accounts a
WHERE a.balance <> COALESCE((
    SELECT SUM(CASE e.direction WHEN 'CREDIT' THEN e.entry_amount ELSE -e.entry_amount END)
    FROM ledger_entries e WHERE e.account_id = a.id), 0);

-- name: HoldSumMismatches :one
SELECT count(*)::bigint FROM accounts a
WHERE a.held_amount <> COALESCE((
    SELECT SUM(h.hold_amount) FROM holds h
    WHERE h.account_id = a.id AND h.status = 'HELD'), 0);

-- name: HoldBoundsMismatches :one
SELECT count(*)::bigint FROM accounts
WHERE type = 'USER' AND (balance < 0 OR held_amount < 0 OR held_amount > balance);

-- name: TotalBalanceMismatches :one
SELECT CASE WHEN
    (SELECT COALESCE(SUM(balance), 0) FROM accounts) =
    (SELECT COALESCE(SUM(CASE direction WHEN 'CREDIT' THEN entry_amount ELSE -entry_amount END), 0) FROM ledger_entries)
    THEN 0::bigint ELSE 1::bigint END;

-- name: CountTransferTransactions :one
SELECT count(*)::bigint FROM ledger_transactions
WHERE kind = 'TRANSFER' AND transfer_id = ANY(sqlc.arg('ids')::uuid[]);

-- name: SaveReconciliationRun :exec
INSERT INTO reconciliation_runs (id, started_at, finished_at, mode, checks)
VALUES ($1, $2, $3, $4, $5);

-- name: PruneReconciliationRuns :execrows
DELETE FROM reconciliation_runs WHERE started_at < $1;

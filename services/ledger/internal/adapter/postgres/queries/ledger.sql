-- name: LockAccounts :many
SELECT * FROM accounts
WHERE id = ANY(sqlc.arg('ids')::uuid[])
ORDER BY id
FOR UPDATE;

-- name: InsertTransaction :one
INSERT INTO ledger_transactions (id, transfer_id, kind)
VALUES ($1, $2, $3)
RETURNING *;

-- name: InsertEntry :exec
INSERT INTO ledger_entries (transaction_id, account_id, direction, entry_amount, entry_role, balance_after)
VALUES ($1, $2, $3, $4, $5, $6);

-- name: ApplyBalance :exec
UPDATE accounts
SET balance = balance + $2,
    held_amount = held_amount + $3,
    version = version + 1,
    updated_at = now()
WHERE id = $1;

-- name: TransactionByTransfer :one
SELECT * FROM ledger_transactions WHERE transfer_id = $1 AND kind = $2;

-- name: EntriesByTransaction :many
SELECT * FROM ledger_entries WHERE transaction_id = $1 ORDER BY id;

-- name: ListEntries :many
SELECT * FROM ledger_entries
WHERE account_id = $1
  AND (sqlc.narg('before_id')::bigint IS NULL OR id < sqlc.narg('before_id'))
  AND (sqlc.narg('from_ts')::timestamptz IS NULL OR created_at >= sqlc.narg('from_ts'))
  AND (sqlc.narg('to_ts')::timestamptz IS NULL OR created_at <= sqlc.narg('to_ts'))
ORDER BY id DESC
LIMIT sqlc.arg('page_limit')::bigint;

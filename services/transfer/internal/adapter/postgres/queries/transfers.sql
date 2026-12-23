-- name: InsertTransfer :one
INSERT INTO transfers (id, user_id, sender_account_id, receiver_account_id, amount, currency, status, note, trace_id, deadline_at, created_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
RETURNING *;

-- name: InsertStatusChange :exec
INSERT INTO transfer_status_history (transfer_id, from_status, to_status, reason)
VALUES ($1, $2, $3, $4);

-- name: TransferByID :one
SELECT * FROM transfers WHERE id = $1;

-- name: ListTransfers :many
SELECT * FROM transfers
WHERE user_id = $1
  AND (sqlc.narg('before_id')::uuid IS NULL OR id < sqlc.narg('before_id'))
ORDER BY id DESC
LIMIT sqlc.arg('page_limit')::bigint;

-- name: ListStatusHistory :many
SELECT * FROM transfer_status_history WHERE transfer_id = $1 ORDER BY id;

-- name: LockTransfer :one
SELECT * FROM transfers WHERE id = $1 FOR UPDATE;

-- name: UpdateTransferStatus :execrows
UPDATE transfers
SET status = sqlc.arg('next_status'),
    failure_reason = sqlc.narg('failure_reason'),
    version = version + 1,
    updated_at = now()
WHERE id = sqlc.arg('id')
  AND version = sqlc.arg('expected_version')
  AND status = sqlc.arg('expected_status');

-- name: LockDueTransfers :many
SELECT * FROM transfers
WHERE status IN ('PENDING','RISK_APPROVED','FUNDS_HELD') AND deadline_at <= now()
ORDER BY deadline_at
LIMIT sqlc.arg(page_limit)::bigint
FOR UPDATE SKIP LOCKED;

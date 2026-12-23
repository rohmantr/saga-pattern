-- name: InsertHold :one
INSERT INTO holds (id, transfer_id, account_id, hold_amount, fee_amount, status, expires_at)
VALUES ($1, $2, $3, $4, $5, 'HELD', $6)
RETURNING *;

-- name: LockHold :one
SELECT * FROM holds WHERE transfer_id = $1 FOR UPDATE;

-- name: SetHoldStatus :exec
UPDATE holds SET status = $2, updated_at = now() WHERE id = $1;

-- name: AdvisoryLockTransfer :exec
SELECT pg_advisory_xact_lock(hashtextextended(sqlc.arg(transfer_id)::text, 0));

-- name: InsertReleaseTombstone :exec
INSERT INTO release_tombstones (transfer_id, reason)
VALUES ($1, $2)
ON CONFLICT (transfer_id) DO NOTHING;

-- name: ReleaseTombstoneExists :one
SELECT EXISTS (SELECT 1 FROM release_tombstones WHERE transfer_id = $1);

-- name: LockExpiredHolds :many
SELECT * FROM holds
WHERE status = 'HELD' AND expires_at <= now()
ORDER BY expires_at
LIMIT sqlc.arg(page_limit)::bigint
FOR UPDATE SKIP LOCKED;

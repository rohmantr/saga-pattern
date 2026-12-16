-- name: InsertHold :one
INSERT INTO holds (id, transfer_id, account_id, hold_amount, fee_amount, status, expires_at)
VALUES ($1, $2, $3, $4, $5, 'HELD', $6)
RETURNING *;

-- name: LockHold :one
SELECT * FROM holds WHERE transfer_id = $1 FOR UPDATE;

-- name: SetHoldStatus :exec
UPDATE holds SET status = $2, updated_at = now() WHERE id = $1;

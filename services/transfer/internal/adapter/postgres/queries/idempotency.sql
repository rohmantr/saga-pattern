-- name: InsertIdempotencyKey :execrows
INSERT INTO idempotency_keys (user_id, idem_key, request_hash, expires_at)
VALUES ($1, $2, $3, $4)
ON CONFLICT DO NOTHING;

-- name: GetIdempotencyKey :one
SELECT * FROM idempotency_keys WHERE user_id = $1 AND idem_key = $2;

-- name: CompleteIdempotencyKey :exec
UPDATE idempotency_keys
SET response_status = $3, response_body = $4, transfer_id = $5
WHERE user_id = $1 AND idem_key = $2;

-- name: DeleteExpiredIdempotencyKeys :execrows
DELETE FROM idempotency_keys
WHERE (user_id, idem_key) IN (
    SELECT user_id, idem_key
    FROM idempotency_keys
    WHERE expires_at < now()
    LIMIT $1
);

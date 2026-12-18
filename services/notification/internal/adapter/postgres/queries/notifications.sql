-- name: InsertNotification :execrows
INSERT INTO notifications (
    id, event_id, event_type, transfer_id, status,
    sender_account_id, receiver_account_id, amount_minor, currency, reason,
    attempts, next_attempt_at, created_at
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
ON CONFLICT (event_id) DO NOTHING;

-- name: ListDueNotifications :many
SELECT id, event_id, event_type, transfer_id, status, sender_account_id, receiver_account_id,
       amount_minor, currency, reason, attempts, next_attempt_at, last_error, created_at
FROM notifications
WHERE status = 'PENDING'
  AND next_attempt_at <= $2
ORDER BY next_attempt_at, id
LIMIT $1::bigint
FOR UPDATE SKIP LOCKED;

-- name: MarkNotificationSent :exec
UPDATE notifications
SET status = 'SENT', attempts = $2, last_error = ''
WHERE id = $1 AND status = 'PENDING';

-- name: MarkNotificationFailed :exec
UPDATE notifications
SET status = 'FAILED', attempts = $2, last_error = $3
WHERE id = $1 AND status = 'PENDING';

-- name: RecordNotificationAttempt :exec
UPDATE notifications
SET attempts = $2, last_error = $3, next_attempt_at = $4
WHERE id = $1 AND status = 'PENDING';
-- name: DeferNotificationAttempt :exec
UPDATE notifications
SET next_attempt_at = $2
WHERE id = $1 AND status = 'PENDING';

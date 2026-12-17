-- name: InsertOutbox :exec
INSERT INTO outbox (id, aggregate_type, aggregate_id, subject, payload, headers, created_at)
VALUES ($1, $2, $3, $4, $5, $6, $7);

-- name: ClaimUnpublishedOutbox :many
SELECT o.id, o.aggregate_type, o.aggregate_id, o.subject, o.payload, o.headers, o.created_at
FROM outbox o
WHERE o.published_at IS NULL
  AND NOT EXISTS (
      SELECT 1 FROM outbox prev
      WHERE prev.aggregate_id = o.aggregate_id
        AND prev.published_at IS NULL
        AND (prev.created_at, prev.id) < (o.created_at, o.id)
  )
ORDER BY o.created_at, o.id
FOR UPDATE OF o SKIP LOCKED
LIMIT $1::bigint;

-- name: MarkOutboxPublished :exec
UPDATE outbox SET published_at = now() WHERE id = $1;

-- name: InsertProcessedEvent :execrows
INSERT INTO processed_events (consumer, event_id)
VALUES ($1, $2)
ON CONFLICT DO NOTHING;

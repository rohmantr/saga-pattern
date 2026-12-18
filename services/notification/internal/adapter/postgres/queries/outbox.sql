-- name: InsertOutbox :exec
INSERT INTO outbox (id, aggregate_type, aggregate_id, subject, payload, headers, created_at)
VALUES ($1, $2, $3, $4, $5, $6, $7);

-- name: InsertProcessedEvent :execrows
INSERT INTO processed_events (consumer, event_id)
VALUES ($1, $2)
ON CONFLICT DO NOTHING;
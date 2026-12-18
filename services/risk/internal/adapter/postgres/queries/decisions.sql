-- name: InsertDecision :execrows
INSERT INTO risk_decisions (id, transfer_id, sender_account_id, amount_minor, currency, decision, reason_code, rules_hit, created_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
ON CONFLICT (transfer_id) DO NOTHING;

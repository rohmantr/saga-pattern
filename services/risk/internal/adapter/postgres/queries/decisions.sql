-- name: InsertDecision :execrows
INSERT INTO risk_decisions (id, transfer_id, sender_account_id, amount_minor, currency, decision, reason_code, rules_hit, created_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
ON CONFLICT (transfer_id) DO NOTHING;

-- name: SumApprovedToday :one
SELECT COALESCE(SUM(amount_minor), 0)::bigint
FROM risk_decisions
WHERE sender_account_id = $1
  AND decision = 'APPROVED'
  AND created_at >= date_trunc('day', now() AT TIME ZONE 'Asia/Jakarta') AT TIME ZONE 'Asia/Jakarta'
  AND created_at < (date_trunc('day', now() AT TIME ZONE 'Asia/Jakarta') + interval '1 day') AT TIME ZONE 'Asia/Jakarta';

-- name: LockRiskAccount :exec
SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0));

-- name: CountDecisionsSince :one
SELECT count(*)::bigint
FROM risk_decisions
WHERE sender_account_id = $1
  AND created_at >= $2;

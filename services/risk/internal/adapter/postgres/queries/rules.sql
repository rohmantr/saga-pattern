-- name: ListRules :many
SELECT code, params, enabled, created_at, updated_at
FROM risk_rules
ORDER BY code;
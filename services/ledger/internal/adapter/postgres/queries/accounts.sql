-- name: InsertAccount :execrows
INSERT INTO accounts (id, owner_id, type, currency, status)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT DO NOTHING;

-- name: AccountByOwner :one
SELECT * FROM accounts
WHERE owner_id = $1 AND type = 'USER' AND currency = $2;

-- name: AccountByID :one
SELECT * FROM accounts WHERE id = $1;

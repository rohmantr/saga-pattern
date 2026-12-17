# transfer-service

`transferd` — create a transfer and read it back: detail, status history, and
the caller's list. M2 builds the API surface and persistence; the saga that
moves money runs in M3.

## Endpoints

| Method | Path | Behavior |
|---|---|---|
| POST | `/v1/transfers` | Requires `Idempotency-Key`; stores a `PENDING` transfer with `deadline_at`, answers `202`, replays stored responses |
| GET | `/v1/transfers/{id}` | Detail, owner only (`404` for anyone else) |
| GET | `/v1/transfers/{id}/history` | Status history ascending, owner only |
| GET | `/v1/transfers` | Caller's transfers newest first, `limit` default 50 / max 200, `cursor` = raw transfer id |
| GET | `/healthz`, `/readyz` | Liveness and readiness (pool ping) |

`amount` is a JSON string integer (`"15000"`) in request and response; a JSON
number is `400 VALIDATION_ERROR`. Currency is `IDR` only. Sender and receiver
must differ (`422 SAME_ACCOUNT`). Identity comes from `X-Dev-User-ID` (UUID)
and only while `APP_ENV=dev`; outside dev every call is `401 UNAUTHENTICATED`.
The response carries `deadline_at = created_at + TRANSFER_DEADLINE`.

## Idempotency

Every `POST /v1/transfers` requires `Idempotency-Key`: 1..255 printable ASCII
characters, used as-is (no trimming, case-sensitive, not required to be a
UUID). Missing or empty is `400 IDEMPOTENCY_KEY_REQUIRED`; any other invalid
value is `400 VALIDATION_ERROR`. Keys are scoped per user.

The request hash is SHA-256 over the canonical fields `sender_account_id`,
`receiver_account_id`, `amount`, `currency`, and `note`; JSON formatting and
field order do not matter, and an absent note hashes like an empty note. A
retry with the same key and hash replays the stored status and body with
`Idempotent-Replayed: true`, whatever the transfer's current status is. The
same key with a different hash is `422 IDEMPOTENCY_KEY_REUSED`.

The key row, transfer, initial history, and stored response commit in one
transaction (ADR-011), so a failure leaves neither a key without a transfer
nor a transfer without a key. A key row without a stored response is the
`409 REQUEST_IN_PROGRESS` guard with `Retry-After: 1`; normal requests never
produce it, and the test creates it directly as a fixture. Keys expire after
`IDEMPOTENCY_TTL`; an in-process job deletes expired keys every
`IDEMPOTENCY_CLEANUP_INTERVAL` in batches of at most 1000, and a cleaned key
behaves like a brand new key on reuse.

Until M3's saga runs, every transfer stays `PENDING` after creation —
deliberate, documented M2 behavior, not a defect.

Also known and recorded in the spec: sender account ownership is not verified
in M2 because `transfer_db` has no account data; the gap closes in M3.

## Configuration

| Variable | Default | Notes |
|---|---|---|
| `DATABASE_URL` | — | required |
| `HTTP_ADDR` | `:8082` | |
| `APP_ENV` | `dev` | only `dev` enables the dev identity header |
| `LOG_LEVEL` | `info` | |
| `TRANSFER_DEADLINE` | `60s` | must be in `(0, 10m]` |
| `IDEMPOTENCY_TTL` | `24h` | how long a key is retained; must be > 0 |
| `IDEMPOTENCY_CLEANUP_INTERVAL` | `10m` | expired-key cleanup period; must be > 0 |

## Development

```sh
make sqlc     # regenerates ledger and transfer sqlc code
make test     # go test -race ./...
```
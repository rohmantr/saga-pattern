# transfer-service

`transferd` — create a transfer, read it back, and orchestrate the saga that
moves the money. The HTTP API is M2; the event backbone and happy-path saga are
M3.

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

The key row, transfer, initial history, `transfer.initiated` outbox event, and
stored response commit in one transaction (ADR-011), so a failure leaves
neither a key without a transfer nor a transfer without a key. A key row
without a stored response is the `409 REQUEST_IN_PROGRESS` guard with
`Retry-After: 1`; normal requests never produce it, and the test creates it
directly as a fixture.

## Saga (M3)

Transfers move `PENDING → RISK_APPROVED → FUNDS_HELD → COMPLETED | FAILED`.
`transferd` writes every state change and its outgoing event to the `outbox`
table in the same transaction; a polling relay publishes with `Nats-Msg-Id =
event_id`, so a crash between commit and publish retries the publish.

| Event | Consumer | Effect |
|---|---|---|
| `transfer.initiated.v1` | risk-stub (dev/stub) | auto-approves with `risk.approved.v1` |
| `risk.approved.v1` | transfer saga | `RISK_APPROVED`, emits `ledger.hold.requested.v1` |
| `ledger.funds.held.v1` | transfer saga | `FUNDS_HELD`, emits `ledger.capture.requested.v1` |
| `ledger.transfer.captured.v1` | transfer saga | `COMPLETED`, emits `transfer.completed.v1` |

`RISK_STUB_ENABLED` defaults to true only when `APP_ENV` is `dev` or `stub`;
enabling it in any other environment fails startup. It is a stub, not a risk
engine — `TODO(BND-022)` removes it in M5.

Consumers are idempotent: `(consumer, event_id)` is checked and recorded in
the same transaction as the business effect, so duplicate deliveries (T-06)
change nothing. Status updates use optimistic locking on `version` + `status`;
a changed row is re-evaluated instead of silently ignored.

Every transfer status change and ledger operation also writes an
`audit.record.v1` event to the same outbox (stub until M10). Audit events
accumulate in the `AUDIT` stream until audit-service exists.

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
| `NATS_URL` | — | empty disables the relay and consumers (degraded mode) |
| `OUTBOX_POLL_INTERVAL` | `100ms` | relay poll period, must be > 0 |
| `OUTBOX_BATCH_SIZE` | `100` | relay batch size, must be > 0 |
| `JETSTREAM_MAX_DELIVER` | `5` | per-command delivery attempts before DLQ |
| `JETSTREAM_ACK_WAIT` | `30s` | consumer ack wait |
| `JETSTREAM_MAX_ACK_PENDING` | `100` | per-consumer in-flight cap |
| `JETSTREAM_DEDUP_WINDOW` | `5m` | JetStream duplicate window |
| `RISK_STUB_ENABLED` | `true` in dev/stub | auto-approve risk; rejected elsewhere |

`ledger.entries.posted` is deferred to M11. Outbox and `processed_events`
cleanup is deferred to M4/M6. NATS ACLs are deferred to M7/M8.

## Development

```sh
make proto   # regenerates protobuf code (buf)
make sqlc    # regenerates ledger and transfer sqlc code
make test    # go test -race ./...
```

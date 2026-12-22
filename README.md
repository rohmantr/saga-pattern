# saga-pattern

[![ci](https://github.com/rohmantr/saga-pattern/actions/workflows/ci.yml/badge.svg)](https://github.com/rohmantr/saga-pattern/actions/workflows/ci.yml)

Go monorepo for an event-driven wallet/payment simulation: double-entry ledger, sagas, transactional outbox, and idempotent consumers across services.

> **Disclaimer:** this is a learning/portfolio simulation. No real money, no bank or payment-provider integration, and no claim of compliance with payment or identity regulation. The hand-rolled auth service is a teaching tool, not a production IdP.

## Layout

```
pkg/        shared libraries (money, logger, config, errorsx, httpx)
services/   one service per directory (ledger has code; others land per TRD milestone)
proto/      event and gRPC schemas (buf)
deploy/     docker-compose for local infrastructure (see deploy/README.md)
test/       e2e, load (k6), chaos suites
.github/    CI, PR/issue templates, CODEOWNERS
```

Specs and architecture decisions live in the vault, not the repo: TRD v1 (Tier 1 baseline) and v2 (Tier 2 delta) under `02-Application/Projects/saga-pattern/trd/`, ADR-000..010 under `02-Application/Projects/saga-pattern/docs/adr/`. Operationally-needed runbooks are mirrored into [`docs/runbooks/`](docs/runbooks/). Coding standards are in [CODING_STANDARDS.md](CODING_STANDARDS.md).

## Commands

| Command | Effect |
|---|---|
| `make up` | create `.env` from `.env.example` if missing, start Tier 1 infra: Postgres 19, NATS JetStream, Redis, OTel Collector, Tempo, Prometheus, Grafana |
| `make down` | stop containers, keep volumes |
| `make reset` | stop containers and delete volumes |
| `make test` | `go test -race ./...` (the `invariants` build tag is excluded) |
| `make invariants` | CI-sized invariant harness: 200 transfers, seed 42, real processes + testcontainers |
| `make invariants-full` | 10,000-transfer invariant run; local AC gate, not CI |
| `make lint` | golangci-lint when installed, else `go vet` |
| `make check` | everything CI runs, minus the container jobs: gofmt, vet, build, guards, tests, sqlc drift, lint |
| `make vuln` | `govulncheck` and `gitleaks` (installs them when missing) |
| `make fmt` / `make tidy` | gofmt / go mod tidy |
| `make sqlc` | Regenerate ledger and transfer query code with pinned sqlc |
| `make proto` | Regenerate protobuf event code with buf |

Tier 2 infra (MinIO, Mailpit) uses the `tier2` profile: `docker compose -f deploy/docker-compose.yml --env-file .env --profile tier2 up -d`.

The invariant harness lives in `test/invariants` behind the `invariants` build tag, so plain `go test ./...` skips it. It takes `INVARIANTS_TRANSFERS` (default 200) and `INVARIANTS_SEED` (default 42); the latest results are recorded in [`docs/perf/invariants.md`](docs/perf/invariants.md).

## Configuration

Every host-facing deployment value — image tags, host ports, credentials — comes from `.env`, never from the compose file. Container-internal ports (Postgres `5432`, NATS `4222`/`8222`, Redis `6379`, MinIO `9000`/`9001`, Mailpit `1025`/`8025`) are each service's own listening port and stay literal in the compose file; only the host side of every port mapping is `${...}`. The compose file fails with an explicit error if a required variable is unset or empty.

`make up` copies `.env.example` to `.env` on first run; edit `.env` to change anything. Defaults: Postgres 19, NATS 4222 (HTTP 8222), Redis 6379, MinIO 9000 (console 9001), Mailpit SMTP 1025 (UI 8025). Credentials are throwaway local values, and `.env` is gitignored.

Postgres creates one database per service on first start (see [`deploy/README.md`](deploy/README.md)). Mock SMTP uses Mailpit instead of the TRD's MailHog: MailHog is unmaintained and amd64-only, while Mailpit speaks the same SMTP (1025) and UI (8025) endpoints.

Prometheus and Grafana are part of the default profile. Grafana provisions its datasources and the five dashboards from `deploy/grafana/` on startup; the entry point is http://localhost:3000 (login from `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD`). Prometheus scrapes the host services at `host.docker.internal:8081..8084` and loads the alert rules from `deploy/prometheus/rules/`.

## Ledger service

`services/ledger` runs migrations on startup (`migrations/`, embedded via golang-migrate), then serves
`/healthz` and `/readyz`. Configuration (see `.env.example`):

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | required | `ledger` database DSN |
| `HTTP_ADDR` | `:8081` | listen address |
| `APP_ENV` | `dev` | `dev` enables the dev identity header (M1 query API) |
| `LOG_LEVEL` | `info` | slog level |
| `HOLD_TTL` | `120s` | fallback hold lifetime when the event carries no `expires_at`, must be within (0, 10m] |
| `HOLD_EXPIRY_SCAN_INTERVAL` | `5s` | hold expiry worker sweep interval |
| `HOLD_EXPIRY_SCAN_BATCH` | `100` | max holds released per sweep |

Generated query code lives in `services/ledger/internal/adapter/postgres/sqlc`; edit SQL under
`queries/` and run `make sqlc`. CI fails when generated code is stale.

M1 serves a read-only API (identity is the dev-only `X-Dev-Account-ID` header; missing → 401,
another owner's account → 404):

| Method | Path | Notes |
|---|---|---|
| `GET` | `/v1/accounts/{id}` | balance, held_amount, available |
| `GET` | `/v1/accounts/{id}/entries` | `limit` 1..200 (default 50), `cursor`, `from`/`to` RFC3339 |

## Transfer service and saga (M3)

`services/transfer` (port 8082) creates transfers and orchestrates the saga. `POST /v1/transfers`
requires `Idempotency-Key`, answers `202` with a `PENDING` transfer, and writes `transfer.initiated`
to its outbox in the same transaction. `services/ledger` consumes `ledger.hold.requested` and
`ledger.capture.requested`, moves the money, and publishes `ledger.funds.held` /
`ledger.transfer.captured`. A polling relay publishes outbox rows with `Nats-Msg-Id = event_id`;
consumers record `(consumer, event_id)` before committing, so duplicate deliveries are harmless.

`services/risk` (port 8083) consumes `transfer.initiated`, records one risk decision per transfer,
and publishes `risk.approved`. NATS is optional: leave `NATS_URL` empty and the HTTP API still works
while the relay/consumers stay idle. See `services/transfer/README.md` for the state machine, event table,
and configuration. `ledger.entries.posted`, outbox cleanup, and NATS ACLs are later milestones.

## Failed paths (M4)

Failed transfers always end in one correct conclusion: a risk rejection, hold failure, or capture
failure produces `FAILED` with a canonical failure reason from `pkg/reason`, and any hold that was
created is released. Ledger keeps the hold deadline carried by `ledger.hold.requested`, rejects
capture past it, and a background worker releases expired holds; a release tombstone makes a hold
arriving after the release impossible. Transfer's timeout worker scans non-final transfers past
their deadline and reuses the saga transition function, so consumer and worker cannot diverge.

| Variable | Default | Meaning |
|---|---|---|
| `TRANSFER_DEADLINE` | `60s` | transfer deadline before the timeout worker fails it |
| `TIMEOUT_SCAN_INTERVAL` | `5s` | timeout worker sweep interval |
| `TIMEOUT_SCAN_BATCH` | `100` | max transfers timed out per sweep |

Both services serve `GET /metrics` (Prometheus text format, no auth until M8) built on
`prometheus/client_golang` (the one new dependency, approved on the M4 grilling) with
`payflow_timeout_total`, `payflow_hold_expired_total`, `payflow_stale_event_total`, and
`payflow_dlq_messages_total`. Poison and over-retried messages land in `payflow.dlq.<consumer>`;
`go run ./tools/dlqctl list|inspect|replay` handles them (replay needs `--yes`), see
[`docs/runbooks/dlq.md`](docs/runbooks/dlq.md).

## Notification service (M5/M6)

Notification consumes `transfer.completed` and `transfer.failed` and writes one `PENDING`
notification row; a delivery worker sends it to the webhook target and retries on a backoff
schedule. Its handler returns no outbox events, so notification has **no relay by design**: it
never writes outbox rows and therefore publishes no `payflow_outbox_pending{service}` series.
The `outbox` table exists in its schema only for the shared idempotent-consumer transaction
shape; the outbox backlog alert consequently covers transfer, ledger and risk only.

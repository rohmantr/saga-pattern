# saga-pattern (Bendahara)

Go monorepo for an event-driven wallet/payment simulation: double-entry ledger, sagas, transactional outbox, and idempotent consumers across services.

> **Disclaimer:** this is a learning/portfolio simulation. No real money, no bank or payment-provider integration, and no claim of compliance with payment or identity regulation. The hand-rolled auth service (TRD v2) is a teaching tool, not a production IdP.

## Layout

```
pkg/        shared libraries (money, logger, config)
services/   one service per directory (empty until its milestone; see TRD)
deploy/     docker-compose for local infrastructure
.github/    CI
```

Specs live in the TRD (vault: `02-Application/Projects/saga-pattern/trd/`), versions v1 (Tier 1 baseline) and v2 (Tier 2 delta). Architecture decisions ADR-001..010 live in the vault too (`02-Application/Projects/saga-pattern/docs/adr/`); coding standards are in [CODING_STANDARDS.md](CODING_STANDARDS.md).

## Commands

| Command | Effect |
|---|---|
| `make up` | create `.env` from `.env.example` if missing, start local infra: Postgres 17, NATS JetStream, Redis, MinIO, Mailpit |
| `make down` | stop infra and delete its volumes |
| `make test` | `go test -race ./...` |
| `make lint` | golangci-lint when installed, else `go vet` |
| `make fmt` / `make tidy` | gofmt / go mod tidy |

## Configuration

Every host-facing deployment value — image tags, host ports, credentials — comes from `.env`, never from the compose file. Container-internal ports (Postgres `5432`, NATS `4222`/`8222`, Redis `6379`, MinIO `9000`/`9001`, Mailpit `1025`/`8025`) are each service's own listening port and stay literal in the compose file; only the host side of every port mapping is `${...}`. The compose file fails with an explicit error if a required variable is unset or empty.

`make up` copies `.env.example` to `.env` on first run; edit `.env` to change anything. Defaults: Postgres 19, NATS 4222 (HTTP 8222), Redis 6379, MinIO 9000 (console 9001), Mailpit SMTP 1025 (UI 8025). Credentials are throwaway local values, and `.env` is gitignored.

Mock SMTP uses Mailpit instead of the TRD's MailHog: MailHog is unmaintained and amd64-only, while Mailpit speaks the same SMTP (1025) and UI (8025) endpoints.
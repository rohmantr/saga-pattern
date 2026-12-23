# Security baseline (Tier 1)

Status of the M7 Tier 1 hardening (BND-028), and what is deliberately left out.
Related: ADR-023 (per-service DB role + migration seam).

## Database roles

Each service logs in as its own Postgres role; migrations run as the owner on
`MIGRATE_DATABASE_URL`, and the runtime pool uses `DATABASE_URL`.

| Database | Role | Grants |
|---|---|---|
| ledger | `ledger_svc` | SELECT+INSERT on `ledger_entries`, `ledger_transactions`, `release_tombstones`, `processed_events`; SELECT+INSERT+UPDATE on `accounts`, `holds`, `outbox`; SELECT+INSERT+DELETE on `reconciliation_runs` |
| transfer | `transfer_svc` | SELECT+INSERT+UPDATE on `transfers`, `transfer_status_history`, `outbox`; INSERT on `processed_events`; SELECT+INSERT+UPDATE+DELETE on `idempotency_keys` |
| risk | `risk_svc` | SELECT on `risk_rules`; SELECT+INSERT on `risk_decisions`; SELECT+INSERT+UPDATE on `outbox`; INSERT on `processed_events` |
| notification | `notification_svc` | SELECT+INSERT+UPDATE on `notifications`, `outbox`; INSERT on `processed_events` |

No `*_svc` role holds DDL, and none can UPDATE/DELETE `ledger_entries` or
`ledger_transactions` — immutability is now a grant, not only a trigger.
Roles and grants come from `deploy/postgres/init/02-roles.sql`; passwords are
throwaway local values in `.env.example` (production rotation is M8+).

Proof: `test/security/grants_test.go` (`T-13`) runs the shipped SQL file on a
testcontainers Postgres and asserts SQLSTATE `42501` on the denied operations,
with the legitimate writes still passing.

## NATS authentication and ACLs

`deploy/nats/nats.conf` defines four users (`ledgerd`, `transferd`, `riskd`,
`notificationd`) with allow-lists. Each may publish only its own events,
`payflow.audit.record.v1`, and its own `payflow.dlq.<durable>`; it may subscribe
only its consumer's filter subjects. All users need `$JS.API.>`, `$JS.ACK.>`,
and `_INBOX.>` for JetStream. Plaintext passwords, not NKeys/JWT (M8+).

Services read `NATS_USER`/`NATS_PASSWORD`; empty keeps the local unauthenticated
behavior. Proof: `test/security/nats_acl_test.go` runs the conf on a real NATS
container — `riskd` cannot publish `payflow.transfer.*`, anonymous and
wrong-password connections are rejected.

## HTTP hardening

`pkg/httpx` provides `NewServer` (ReadHeaderTimeout 5s, ReadTimeout 30s,
WriteTimeout 30s, IdleTimeout 120s) and `SecurityHeaders`
(`X-Content-Type-Options: nosniff`, `Referrer-Policy: no-referrer`,
`Cache-Control: no-store`, `X-Frame-Options: DENY`). All four mains use both;
`/metrics` is behind the same middleware. `DecodeJSON` (bounded body, unknown
fields, trailing data) is used by transfer's create endpoint; the other services
have no POST endpoint.

## Container images

`deploy/Dockerfile` builds any of the four services with `ARG SERVICE`:
`CGO_ENABLED=0` static binary, `gcr.io/distroless/static-debian12:nonroot`,
no shell, no package manager. The compose `app` profile runs them with
`read_only: true` and `tmpfs: /tmp`.

## Scan results

Local run, 2026-12-23, Trivy `aquasec/trivy:0.66.0` with
`--exit-code 1 --severity HIGH,CRITICAL --ignore-unfixed`:

| Image | Debian base | Go binary |
|---|---|---|
| `ledgerd` | 0 | 0 |
| `transferd` | 0 | 0 |
| `riskd` | 0 | 0 |
| `notificationd` | 0 | 0 |

CI job `trivy` builds all four and fails the build on any HIGH/CRITICAL finding.

## Exceptions and known gaps

- **NATS ACLs are plaintext users.** NKeys/JWT and mTLS are M8+. Credentials
  are visible in the compose environment.
- **`TRANSFER_DATABASE_URL` is empty in compose.** `ledger_svc` has no grant on
  the transfer database, so cross-database reconciliation stays off in the
  compose stack. ADR-022 already noted that production wants a dedicated
  read-only reconciliation role; Tier 1 does not create one.
- **Recon subcommand under the service role.** `ledgerd recon` writes
  `reconciliation_runs` (allowed) and reads the transfer DB; run it with
  `DATABASE_URL` pointing at a role that can read both, or leave it to the
  periodic job with the owner connection.
- **No container healthcheck in the `app` profile.** Distroless has no shell, so
  a `CMD-SHELL` probe cannot run; `/healthz` is still served for operators and
  the e2e harness.
- **Dev identity header** (`X-Dev-User-ID`) is trusted when `APP_ENV=dev`; the
  gateway/JWT path is M8.

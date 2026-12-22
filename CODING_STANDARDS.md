# Coding Standards

Go standards for this repository. Sources, in precedence order: the TRD (vault
`02-Application/Projects/saga-pattern/trd/`), the global `AGENTS.md`, this file.
Where they disagree, the TRD wins; record any deliberate deviation in an ADR.

## Architecture and layout

- One service per directory under `services/`, hexagonal layout:
  `internal/domain` (entities and state machines, zero infrastructure imports),
  `internal/app` (use cases, command/event handlers),
  `internal/adapter/{http,postgres,nats}`, `internal/config`. Dependencies point inward.
- `pkg/` holds shared libraries that are stable and minimal. Code moves into
  `pkg/` only when a second real consumer exists.
- Configuration comes from the environment (12-factor) through `pkg/config`
  (viper, env-only, no config files). No hardcoded deployment values in the
  repo; a missing required value fails the run with a clear error.
- Database per service. No cross-service joins or foreign keys. UUIDv7 IDs,
  `TIMESTAMPTZ` in UTC, money as `BIGINT`.

## Errors

- Domain errors are typed (sentinel or typed structs) and wrapped with `%w`;
  adapters map them to API error codes at the boundary.
- Never swallow an error, never log-and-continue on a state-changing path,
  never use `panic` for control flow.
- Validate untrusted input at the trust boundary, not deep in the domain.

## Context and concurrency

- `context.Context` is the first parameter of every function doing I/O;
  deadlines and cancellation are always propagated, never dropped.
- Every goroutine has a stop path (`context` or `errgroup`). Graceful shutdown
  completes within 30s (NFR-AVL-05).
- No mutable global state; dependencies are injected through constructors.

## Money

- Money is `money.Amount` (`int64` rupiah). No `float64`, no raw `int64` in
  business logic (NFR-INT-06, ADR-006).
- Arithmetic uses the overflow-checked operations (`Add`, `Sub`); fee math is
  integer-only with documented half-up rounding (FR-FEE-02).
- Across the API boundary money is a JSON string (`"15000"`), never a JSON
  number, so clients never parse it as a float (ADR-006).

## Logging, audit, secrets

- Structured logging through `slog` (JSON in non-development environments).
  Log events, not payloads; keys stable and searchable.
- Secrets never reach logs, metrics, events, or audit metadata: no passwords,
  tokens, PINs, TOTP seeds (FR-AUD-06). Redact before emitting.
- Actions that change financial or identity state emit an audit record in the
  same transaction as the action, via outbox (FR-AUD-01).
- No credentials in the repo. `.env` is gitignored; `.env.example` carries
  throwaway local values only.

## Testing

- Table-driven tests; concurrency code is covered by `go test -race`.
- Coverage targets (NFR-MNT-05): domain packages at least 80%;
  `auth/crypto`, `audit/chain`, `fee` at least 90%.
- Tests reference the TRD requirement IDs they pin (TRD v1 17.2).
- Counter-reading test helpers return `uint64`, never `float64`: the money
  guard rejects float in `services/` and the guard is the contract, not a
  nuisance to route around.
- Every new endpoint gets an authorization test covering object ownership
  (BOLA) and roles (NFR-MNT-06).
- New behavior ships with tests; bug fixes ship with a regression test.

## Comments and naming

- A comment only where the code does not say it: the reason, the constraint,
  the platform trap. One line; two when the second carries a new fact.
  No banners, no step-by-step narration, no decorative emoji.
- Explicit names over abbreviations. Early return over deep nesting.

## Git and delivery

- Conventional Commits (`feat(transfer): …`) max 45 char. Branch naming:
  `feat/…`, `fix/…`, `test/…`, `chore/…`, `docs/…`, `ci/…`; branches stay
  short-lived (target under 3 days) and land through squash merge (TRD 23.2).
- Changes land as a PR with CI green; never push to `main` directly, never
  force-push.
- Definition of done per change (TRD 23.2):
  - tests pass, including `-race` for concurrent code
  - `golangci-lint` and `govulncheck` report clean
  - authorization test present for each new endpoint
  - new logs, metrics, and events contain no secrets
  - TRD requirement IDs mentioned in the PR description
  - `make up` works from a clean checkout

## Dependencies

- The Go version is whatever `go.mod` declares; the standard library comes
  first. A new dependency needs a stated reason and explicit approval.
- Third-party images and tools are pinned to explicit versions; where a
  floating tag is used on purpose, the reason is documented next to it.
## What

<!-- One paragraph. What changed, and why. -->

## TRD

Requirement ID(s): <!-- FR-..., NFR-..., T-..., I-..., ADR-... -->

## Definition of Done

- [ ] New tests pass, `go test -race` for concurrent code
- [ ] Lint (`golangci-lint`) and security scans (`govulncheck`, `gosec`, `gitleaks`) green
- [ ] Migrations timestamped, have `down` where possible, backward compatible (expand → migrate → contract)
- [ ] Related docs updated (README, runbook, ADR for new decisions)
- [ ] `make up` still starts from a clean state
- [ ] From M8: authorization tests for new endpoints, audit emission with tests, no secrets in logs/metrics/traces

## Risk

- [ ] Touches migrations, auth/RBAC, payment, API contract, dependencies, or deploy config (explain below)

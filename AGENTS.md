# AGENTS.md

- Spec, TRD, ADR and issue tracker live in the vault (`~/vault/02-Application/Projects/saga-pattern/`), outside git. Read them there; write there only when the user asks.
- Integration branch is `origin/dev`. Branch feature work from it, not from a local feature branch.
- Before pushing: `make check`. Before a dependency bump or a PR: `make vuln`.
- `make invariants` is the CI-sized invariant run; `make invariants-full` is the local 10k gate.
- Coding rules are in `CODING_STANDARDS.md`; runbooks in `docs/runbooks/`.

# Invariant Property Test Report (M6 / BND-027)

**Backlog Item:** BND-027 · `test/invariant-property`  
**Related ADR:** ADR-022 (Cross-Database Reconciliation)  
**Spec Reference:** M6 Spec §4 (Harness uji invarian T-15)

## Overview

The invariant harness verifies system fund integrity and cross-database consistency under high parallel transfer loads and deterministic failure injection.

### Methodology

1. **Environment:** Real service processes (`ledgerd`, `transferd`, `riskd`, `notificationd`) running over isolated Postgres and NATS JetStream testcontainers.
2. **Failure Injection:** Driven deterministically from `INVARIANTS_SEED`:
   - Random service restarts (`ledgerd`, `transferd`, `riskd`) mid-run.
   - Duplicate message publication directly to NATS JetStream to test idempotency and deduplication (`processed_events`).
   - Shortened transfer deadlines and simulated insufficient funds.
3. **Assertions:**
   - **Total System Money:** Sum of all user account balances before and after the test run is exactly conserved.
   - **Full Reconciliation:** Running `ledgerd recon --full` after system quiescence yields **zero mismatches** across all seven invariant checks (`global_balance`, `account_balance`, `hold_sum`, `hold_bounds`, `completed_without_tx`, `failed_with_tx`, `total_balance`) and zero dangling transfers.
   - **Terminal States:** No transfers remain non-terminal past their deadline.

---

## Test Run Results

### CI-Sized Run (`TRANSFERS=200`, `SEED=42`)

- **Command:** `make invariants` (`go test -v -tags=invariants ./test/invariants/...`)
- **Duration:** ~8s of test time (plus container startup and `go run` build)
- **Transfers dispatched:** 200
- **Restarts injected:** 3 — `ledgerd`, `transferd`, `riskd`, one each at seeded points.
- **Duplicate events injected:** 7 (same message id republished to JetStream).
- **Insufficient-funds transfers:** 15.
- **Total money:** `5,000,000` before and after (unchanged).
- **`ledgerd recon --full`:** `global_balance=0 account_balance=0 hold_sum=0 hold_bounds=0 completed_without_tx=0 failed_with_tx=0 total_balance=0 dangling_transfer=0`.
- **Result:** **PASSED**.

### Local Full Run (`TRANSFERS=10000`, `SEED=42`) — User Gate

- **Command:** `make invariants-full`
- **Status:** Not executed in this environment. The 10k run is the local AC gate for the ticket; CI only runs the 200-transfer version.

---

## Running Locally

To run the invariant test suite:

```bash
# CI-sized run (200 transfers)
make invariants

# Custom seed or size
TRANSFERS=500 SEED=123 make invariants

# Full local AC gate (10,000 transfers)
make invariants-full
```

# Runbook: Ledger Reconciliation

**Service:** `ledger-service`  
**Related ADR:** ADR-022 (Cross-Database Reconciliation)  
**Triggers:** `payflow_reconciliation_mismatch_total` metric, Grafana alert.

## Overview

The reconciliation job continuously verifies the integrity of funds across the ledger database and the transfer database (ADR-022). It runs automatically every 5 minutes (incremental) and daily at 02:00 Asia/Jakarta (full run with 30-day run history retention and pruning).

### Checked Invariants

1. **`global_balance` (I-1):** Every ledger transaction is strictly balanced (`SUM(DEBIT) = SUM(CREDIT)`).
2. **`account_balance` (I-2):** Every account's balance matches the sum of its ledger entries (`balance = SUM(CREDIT) - SUM(DEBIT)`).
3. **`hold_sum` (I-4):** Every account's `held_amount` equals the sum of `HELD` holds belonging to it.
4. **`hold_bounds` (I-3):** User accounts satisfy `0 <= held_amount <= balance`.
5. **`completed_without_tx` (I-5):** Every `COMPLETED` transfer in the transfer database has exactly one `TRANSFER` transaction in the ledger.
6. **`failed_with_tx` (I-6):** No `FAILED` transfer in the transfer database has a `TRANSFER` transaction in the ledger.
7. **`total_balance` (I-7 derived, informational):** Sum of all account balances equals the net credit sum across all ledger entries (`SUM(balance) = SUM(CREDIT) - SUM(DEBIT)`). It is a linear projection of the per-account diffs, so it fires only alongside `account_balance`; it does not page on its own (the page would duplicate `account_balance`). The literal top-up/withdraw I-7 replaces it in M11.
8. **`dangling_transfer` (Informational):** Non-final transfers (`PENDING`, `RISK_APPROVED`, `FUNDS_HELD`) whose `deadline_at` is older than `now() - 2 minutes`.

---

## Configuration & Operation

- **`TRANSFER_DATABASE_URL`**: Connection string to the read-only transfer database view. If unset or empty, the reconciliation job is disabled and readiness (`/readyz`) remains green.
- **`RECONCILE_INTERVAL`**: Cadence for incremental runs (default `5m`).
- **`RECONCILE_FULL_HOUR`**: Hour for the daily full run in Asia/Jakarta (default `2`).
- **`RECONCILE_FULL_MINUTE`**: Minute for the daily full run (default `0`).

### Running Manually

Operators can trigger a full reconciliation run on-demand via the ledger daemon subcommand:

```bash
ledgerd recon --full
```

---

## Incident Response & Remediation

When a mismatch counter increments (`payflow_reconciliation_mismatch_total{check="..."}`):

1. **Identify the failing check name** from logs (`reconciliation mismatch` warning) or Prometheus metrics.
2. **Invariant Violations (`global_balance`, `account_balance`, `hold_sum`, `hold_bounds`)**:
   - Indicates database corruption, a bypass of the append-only ledger trigger, or race conditions.
   - Inspect `reconciliation_runs` table for the failing run details.
   - Query failing accounts or transactions directly against the ledger database.
   - **Remediation:** Escalate to database administration / engineering. Do not manually mutate balances without an audit trail and an approved mitigation script.
3. **Cross-Database Mismatches (`completed_without_tx`, `failed_with_tx`)**:
   - Indicates outbox relay drop, NATS broker partition, or consumer poison pill during transfer completion/failure handling.
   - **Remediation:** Check transfer service outbox backlog and ledger consumer error logs. Re-publish or manually reconcile the affected transfer ID.
4. **Informational Mismatch (`dangling_transfer`)**:
   - Triggers a warning (not a page). Indicates slow saga steps or expired holds awaiting sweep.
   - **Remediation:** Check timeout worker (`services/transfer`) and hold expiry worker (`services/ledger`).

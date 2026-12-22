#!/usr/bin/env bash
# Repo-wide guards. CI runs this; `make check` runs it before pushing.
set -euo pipefail
cd "$(dirname "$0")/.."

if grep -rnE '\bfloat(32|64)\b' --include='*.go' pkg/money services; then
  echo "money values must use money.Amount (int64), not float32/float64" >&2
  exit 1
fi

if grep -rnE '"(transfer_id|account_id|event_id|user_id)"' --include='*.go' --exclude='*_test.go' pkg/metrics; then
  echo "metrics must not carry transfer_id/account_id/event_id/user_id labels" >&2
  exit 1
fi

if grep -rnE '\[\]string\{[^}]*"(transfer_id|account_id|event_id|user_id)"' --include='*.go' --exclude='*_test.go' pkg services; then
  echo "metric label sets must not carry transfer_id/account_id/event_id/user_id" >&2
  exit 1
fi

if grep -rnE '\b(transfer_id|account_id|event_id|user_id)\b' deploy/grafana/dashboards deploy/prometheus/rules; then
  echo "dashboard and alert queries must not use high-cardinality labels" >&2
  exit 1
fi

echo "guards: ok"

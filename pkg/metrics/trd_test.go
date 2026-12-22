package metrics_test

import (
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/rohmantr/saga-pattern/pkg/metrics"
)

// forbiddenLabels would explode the series count; the CI grep guard is the
// second line of defence, this test is the first.
var forbiddenLabels = []string{"transfer_id", "account_id", "event_id", "user_id"}

func TestTRDMetricsRegisteredWithType(t *testing.T) {
	// Every metric is touched once so its family exists even before traffic.
	metrics.ObserveHTTP("test-service", "GET", "/v1/transfers", "200", time.Second)
	metrics.IncTransfer("COMPLETED")
	metrics.ObserveTransferE2E(time.Second, "COMPLETED")
	metrics.ObserveSagaStep("risk.approved", time.Second)
	metrics.SetOutboxPending("transfer-service", 3)
	metrics.ObserveOutboxPublishLag("transfer-service", time.Second)
	metrics.IncConsumerProcessed("ledger-saga", "ok")
	metrics.IncConsumerRedelivery("ledger-saga")
	metrics.IncDLQ("ledger-saga")
	metrics.IncStaleEvent("ledger-saga", "ledger.release.requested")
	metrics.ObserveLedgerTx("hold", time.Second)
	metrics.ObserveDBLockWait("ledger-service", time.Second)
	metrics.IncHoldExpired()
	metrics.IncReconciliationMismatch("global_balance")

	want := map[string]dto.MetricType{
		"payflow_http_request_duration_seconds": dto.MetricType_HISTOGRAM,
		"payflow_transfers_total":               dto.MetricType_COUNTER,
		"payflow_transfer_e2e_duration_seconds": dto.MetricType_HISTOGRAM,
		"payflow_saga_step_duration_seconds":    dto.MetricType_HISTOGRAM,
		"payflow_outbox_pending":                dto.MetricType_GAUGE,
		"payflow_outbox_publish_lag_seconds":    dto.MetricType_HISTOGRAM,
		"payflow_consumer_processed_total":      dto.MetricType_COUNTER,
		"payflow_consumer_redelivery_total":     dto.MetricType_COUNTER,
		"payflow_dlq_messages_total":            dto.MetricType_COUNTER,
		"payflow_stale_event_total":             dto.MetricType_COUNTER,
		"payflow_ledger_tx_duration_seconds":    dto.MetricType_HISTOGRAM,
		"payflow_db_lock_wait_seconds":          dto.MetricType_HISTOGRAM,
		"payflow_hold_expired_total":            dto.MetricType_COUNTER,
		"payflow_reconciliation_mismatch_total": dto.MetricType_COUNTER,
	}
	families := gather(t)
	for name, typ := range want {
		family, ok := families[name]
		if !ok {
			t.Errorf("%s not registered", name)
			continue
		}
		if family.GetType() != typ {
			t.Errorf("%s type = %v, want %v", name, family.GetType(), typ)
		}
	}
}

func TestNoHighCardinalityLabels(t *testing.T) {
	families := gather(t)
	for name, family := range families {
		if !strings.HasPrefix(name, "payflow_") {
			continue
		}
		for _, m := range family.GetMetric() {
			for _, l := range m.GetLabel() {
				for _, bad := range forbiddenLabels {
					if l.GetName() == bad {
						t.Errorf("%s carries forbidden label %q", name, bad)
					}
				}
			}
		}
	}
}

func gather(t *testing.T) map[string]*dto.MetricFamily {
	t.Helper()
	got, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	out := make(map[string]*dto.MetricFamily, len(got))
	for _, f := range got {
		out[f.GetName()] = f
	}
	return out
}

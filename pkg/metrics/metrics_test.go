package metrics_test

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/rohmantr/saga-pattern/pkg/metrics"
)

func TestDLQCounterVisible(t *testing.T) {
	metrics.IncDLQ("consumer-x")
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() != "payflow_dlq_messages_total" {
			continue
		}
		for _, m := range family.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "consumer" && l.GetValue() == "consumer-x" && m.GetCounter().GetValue() == 1 {
					return
				}
			}
		}
	}
	t.Fatal("payflow_dlq_messages_total{consumer=consumer-x} not found with value 1")
}

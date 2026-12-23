// Package metrics exposes the Payflow Prometheus metrics on the default
// registry. One library only: prometheus/client_golang, prefix payflow_.
package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	timeoutTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "payflow_timeout_total",
		Help: "Transfers failed by the timeout worker.",
	}, []string{"service"})
	holdExpiredTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "payflow_hold_expired_total",
		Help: "Holds released by the hold expiry worker.",
	})
	staleEventTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "payflow_stale_event_total",
		Help: "Saga events ignored because the transfer state did not match.",
	}, []string{"consumer", "event_type"})
	dlqMessagesTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "payflow_dlq_messages_total",
		Help: "Messages routed to the dead-letter queue.",
	}, []string{"consumer"})
	riskDecisionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "payflow_risk_decisions_total",
		Help: "Risk decisions recorded, by decision and reason code.",
	}, []string{"decision", "reason_code"})
	notificationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "payflow_notifications_total",
		Help: "Notification delivery attempts, by resulting status.",
	}, []string{"status"})
	reconciliationMismatchTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "payflow_reconciliation_mismatch_total",
		Help: "Reconciliation mismatches found, by check name.",
	}, []string{"check"})

	httpRequestDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "payflow_http_request_duration_seconds",
		Help:    "HTTP request latency.",
		Buckets: prometheus.DefBuckets,
	}, []string{"service", "method", "route", "status"})
	transfersTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "payflow_transfers_total",
		Help: "Transfers reaching a terminal status.",
	}, []string{"status"})
	transferE2EDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "payflow_transfer_e2e_duration_seconds",
		Help:    "Transfer wall-clock time from creation to terminal status.",
		Buckets: []float64{0.25, 0.5, 1, 2, 3, 4, 5, 7.5, 10, 30},
	}, []string{"outcome"})
	sagaStepDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "payflow_saga_step_duration_seconds",
		Help:    "Duration of one saga event step.",
		Buckets: prometheus.DefBuckets,
	}, []string{"step"})
	outboxPending = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "payflow_outbox_pending",
		Help: "Unpublished outbox rows, recomputed each relay drain.",
	}, []string{"service"})
	outboxPublishLag = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "payflow_outbox_publish_lag_seconds",
		Help:    "Age of an outbox row when the relay publishes it.",
		Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300},
	}, []string{"service"})
	consumerProcessedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "payflow_consumer_processed_total",
		Help: "Messages handled by a consumer, by result.",
	}, []string{"consumer", "result"})
	consumerRedeliveryTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "payflow_consumer_redelivery_total",
		Help: "Messages delivered more than once to a consumer.",
	}, []string{"consumer"})
	ledgerTxDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "payflow_ledger_tx_duration_seconds",
		Help:    "Ledger transaction duration.",
		Buckets: prometheus.DefBuckets,
	}, []string{"operation"})
	dbLockWait = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "payflow_db_lock_wait_seconds",
		Help:    "Time spent waiting for row locks.",
		Buckets: prometheus.DefBuckets,
	}, []string{"service"})
)

func init() {
	prometheus.MustRegister(
		timeoutTotal, holdExpiredTotal, staleEventTotal, dlqMessagesTotal,
		riskDecisionsTotal, notificationsTotal, reconciliationMismatchTotal,
		httpRequestDuration, transfersTotal, transferE2EDuration, sagaStepDuration,
		outboxPending, outboxPublishLag, consumerProcessedTotal, consumerRedeliveryTotal,
		ledgerTxDuration, dbLockWait,
	)
}

func IncTimeout(service string) { timeoutTotal.WithLabelValues(service).Inc() }

func IncHoldExpired() { holdExpiredTotal.Inc() }

func IncStaleEvent(consumer, eventType string) {
	staleEventTotal.WithLabelValues(consumer, eventType).Inc()
}

func IncDLQ(consumer string) { dlqMessagesTotal.WithLabelValues(consumer).Inc() }

func IncRiskDecision(decision, reasonCode string) {
	riskDecisionsTotal.WithLabelValues(decision, reasonCode).Inc()
}

func IncNotification(status string) { notificationsTotal.WithLabelValues(status).Inc() }

func IncReconciliationMismatch(check string) {
	reconciliationMismatchTotal.WithLabelValues(check).Inc()
}

func ObserveHTTP(service, method, route, status string, d time.Duration) {
	httpRequestDuration.WithLabelValues(service, method, route, status).Observe(d.Seconds())
}

func IncTransfer(status string) { transfersTotal.WithLabelValues(status).Inc() }

func ObserveTransferE2E(d time.Duration, outcome string) {
	transferE2EDuration.WithLabelValues(outcome).Observe(d.Seconds())
}

func ObserveSagaStep(step string, d time.Duration) {
	sagaStepDuration.WithLabelValues(step).Observe(d.Seconds())
}

func SetOutboxPending(service string, n int) { outboxPending.WithLabelValues(service).Set(float64(n)) }

func ObserveOutboxPublishLag(service string, d time.Duration) {
	outboxPublishLag.WithLabelValues(service).Observe(d.Seconds())
}

func IncConsumerProcessed(consumer, result string) {
	consumerProcessedTotal.WithLabelValues(consumer, result).Inc()
}

func IncConsumerRedelivery(consumer string) {
	consumerRedeliveryTotal.WithLabelValues(consumer).Inc()
}

func ObserveLedgerTx(operation string, d time.Duration) {
	ledgerTxDuration.WithLabelValues(operation).Observe(d.Seconds())
}

func ObserveDBLockWait(service string, d time.Duration) {
	dbLockWait.WithLabelValues(service).Observe(d.Seconds())
}

func Handler() http.Handler { return promhttp.Handler() }

// Middleware records http_request_duration_seconds by method, chi route
// pattern and status. Labels never come from the request path or query; the
// service is fixed per process.
func Middleware(service string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			rw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(rw, r)
			route := chi.RouteContext(r.Context()).RoutePattern()
			if route == "" {
				route = "unmatched"
			}
			ObserveHTTP(service, r.Method, route, strconv.Itoa(rw.status), time.Since(start))
		})
	}
}

// statusWriter captures the first status code written.
type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

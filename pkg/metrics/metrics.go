// Package metrics exposes the M4 counters on the Prometheus default registry.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	timeoutTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "payflow_timeout_total",
		Help: "Transfers failed by the timeout worker.",
	}, []string{"service"})
	holdExpiredTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "payflow_hold_expired_total",
		Help: "Holds released by the hold expiry worker.",
	}, []string{"service"})
	staleEventTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "payflow_stale_event_total",
		Help: "Saga events ignored because the transfer state did not match.",
	}, []string{"service"})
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
)

func init() {
	prometheus.MustRegister(timeoutTotal, holdExpiredTotal, staleEventTotal, dlqMessagesTotal, riskDecisionsTotal, notificationsTotal)
}

func IncTimeout(service string) { timeoutTotal.WithLabelValues(service).Inc() }

func IncHoldExpired(service string) { holdExpiredTotal.WithLabelValues(service).Inc() }

func IncStaleEvent(service string) { staleEventTotal.WithLabelValues(service).Inc() }

func IncDLQ(consumer string) { dlqMessagesTotal.WithLabelValues(consumer).Inc() }

func IncRiskDecision(decision, reasonCode string) {
	riskDecisionsTotal.WithLabelValues(decision, reasonCode).Inc()
}

func IncNotification(status string) { notificationsTotal.WithLabelValues(status).Inc() }

func Handler() http.Handler { return promhttp.Handler() }

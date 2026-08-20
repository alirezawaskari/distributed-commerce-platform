// Package metrics exposes a shared Prometheus registry plus the handful of
// cross-cutting metrics every service emits (HTTP, RabbitMQ, circuit breaker).
package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	HTTPRequestsTotal   *prometheus.CounterVec
	HTTPRequestDuration *prometheus.HistogramVec

	MessagesPublished    *prometheus.CounterVec
	MessagesConsumed     *prometheus.CounterVec
	MessagesFailed       *prometheus.CounterVec
	MessagesDeadLettered *prometheus.CounterVec
	ConsumeDuration      *prometheus.HistogramVec

	CircuitBreakerState *prometheus.GaugeVec
	RetryAttempts       *prometheus.CounterVec
	IdempotentHits      *prometheus.CounterVec

	registry *prometheus.Registry
}

// New registers all metrics for a service under a dedicated registry.
func New(service string) *Metrics {
	reg := prometheus.NewRegistry()
	prometheus.WrapRegistererWith(prometheus.Labels{"service": service}, reg)

	factory := promauto.With(reg)

	m := &Metrics{
		HTTPRequestsTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "http_requests_total",
			Help: "Total HTTP requests processed.",
		}, []string{"method", "route", "status"}),

		HTTPRequestDuration: factory.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "http_request_duration_seconds",
			Help:    "HTTP request latency in seconds.",
			Buckets: prometheus.DefBuckets,
		}, []string{"method", "route"}),

		MessagesPublished: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "messages_published_total",
			Help: "Total messages published to RabbitMQ.",
		}, []string{"exchange", "routing_key"}),

		MessagesConsumed: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "messages_consumed_total",
			Help: "Total messages successfully consumed and acknowledged.",
		}, []string{"queue"}),

		MessagesFailed: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "messages_failed_total",
			Help: "Total messages that failed processing (before retry/DLQ decision).",
		}, []string{"queue", "reason"}),

		MessagesDeadLettered: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "messages_dead_lettered_total",
			Help: "Total messages routed to a dead-letter queue after exhausting retries.",
		}, []string{"queue"}),

		ConsumeDuration: factory.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "message_consume_duration_seconds",
			Help:    "Time spent processing a single message.",
			Buckets: prometheus.DefBuckets,
		}, []string{"queue"}),

		CircuitBreakerState: factory.NewGaugeVec(prometheus.GaugeOpts{
			Name: "circuit_breaker_state",
			Help: "Circuit breaker state (0=closed, 1=half-open, 2=open).",
		}, []string{"name"}),

		RetryAttempts: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "retry_attempts_total",
			Help: "Total retry attempts made by resilient operations.",
		}, []string{"operation"}),

		IdempotentHits: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "idempotent_duplicate_total",
			Help: "Total operations short-circuited because they were already processed.",
		}, []string{"operation"}),
	}

	m.registry = reg
	return m
}

// Handler exposes the Prometheus scrape endpoint.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// ObserveHTTP records a completed HTTP request.
func (m *Metrics) ObserveHTTP(method, route, status string, dur time.Duration) {
	m.HTTPRequestsTotal.WithLabelValues(method, route, status).Inc()
	m.HTTPRequestDuration.WithLabelValues(method, route).Observe(dur.Seconds())
}

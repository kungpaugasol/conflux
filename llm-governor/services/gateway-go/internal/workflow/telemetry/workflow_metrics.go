package telemetry

import (
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// WorkflowMetrics exposes low-cardinality Prometheus workflow metrics. No
// workflow_id (or tenant) label is ever attached; per-workflow values live in
// Postgres.
type WorkflowMetrics struct {
	active         prometheus.Gauge
	duration       *prometheus.HistogramVec
	executions     *prometheus.CounterVec
	attributionLag prometheus.Histogram
	registry       *prometheus.Registry
}

// NewWorkflowMetrics registers workflow metrics on reg. A private registry is
// created when reg is nil.
func NewWorkflowMetrics(reg prometheus.Registerer) *WorkflowMetrics {
	m := &WorkflowMetrics{}
	var gatherer prometheus.Gatherer
	if reg == nil {
		own := prometheus.NewRegistry()
		reg = own
		m.registry = own
		gatherer = own
	} else if g, ok := reg.(prometheus.Gatherer); ok {
		gatherer = g
	}
	_ = gatherer
	m.active = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "workflows_active",
		Help: "Number of active workflows currently tracked in memory.",
	})
	m.duration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "workflow_duration_seconds",
		Help:    "Workflow duration from creation to terminal status.",
		Buckets: []float64{0.001, 0.01, 0.1, 0.5, 1, 5, 15, 60, 300, 1800, 3600},
	}, []string{"status"})
	m.executions = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "executions_total",
		Help: "Workflow executions by terminal outcome.",
	}, []string{"outcome"})
	m.attributionLag = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "attribution_lag_seconds",
		Help:    "Lag between event occurrence and workflow attribution ingestion.",
		Buckets: []float64{0.001, 0.01, 0.05, 0.1, 0.25, 0.5, 1, 5, 15, 60, 300},
	})
	reg.MustRegister(m.active, m.duration, m.executions, m.attributionLag)
	return m
}

// NewMetrics is an alias for NewWorkflowMetrics.
func NewMetrics(reg prometheus.Registerer) *WorkflowMetrics { return NewWorkflowMetrics(reg) }

// Registry returns the private registry when created with a nil registerer.
func (m *WorkflowMetrics) Registry() *prometheus.Registry {
	if m == nil {
		return nil
	}
	return m.registry
}

// Handler returns a Prometheus HTTP handler for the private registry.
func (m *WorkflowMetrics) Handler() http.Handler {
	if m == nil || m.registry == nil {
		return http.NotFoundHandler()
	}
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// SetActive sets the active workflows gauge.
func (m *WorkflowMetrics) SetActive(n int) {
	if m == nil {
		return
	}
	if n < 0 {
		n = 0
	}
	m.active.Set(float64(n))
}

// ObserveWorkflowDuration observes a completed workflow duration.
func (m *WorkflowMetrics) ObserveWorkflowDuration(status string, seconds float64) {
	if m == nil || seconds < 0 || math.IsNaN(seconds) || math.IsInf(seconds, 0) {
		return
	}
	m.duration.WithLabelValues(sanitizeStatus(status)).Observe(seconds)
}

// RecordWorkflowDuration observes a completed workflow duration.
func (m *WorkflowMetrics) RecordWorkflowDuration(status string, d time.Duration) {
	if d < 0 {
		d = 0
	}
	m.ObserveWorkflowDuration(status, d.Seconds())
}

// IncExecution increments executions_total for a bounded outcome.
func (m *WorkflowMetrics) IncExecution(outcome string) {
	if m == nil {
		return
	}
	m.executions.WithLabelValues(sanitizeOutcome(outcome)).Inc()
}

// AddExecution increments executions_total by delta.
func (m *WorkflowMetrics) AddExecution(outcome string, delta int64) {
	if m == nil || delta <= 0 {
		return
	}
	m.executions.WithLabelValues(sanitizeOutcome(outcome)).Add(float64(delta))
}

// ObserveAttributionLag observes event-to-attribution lag in seconds.
func (m *WorkflowMetrics) ObserveAttributionLag(seconds float64) {
	if m == nil || seconds < 0 || math.IsNaN(seconds) || math.IsInf(seconds, 0) {
		return
	}
	m.attributionLag.Observe(seconds)
}

// ObserveAttributionLagDuration observes event-to-attribution lag.
func (m *WorkflowMetrics) ObserveAttributionLagDuration(d time.Duration) {
	if d < 0 {
		d = 0
	}
	m.ObserveAttributionLag(d.Seconds())
}

func sanitizeStatus(status string) string {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "created", "running", "completed", "failed", "cancelled", "timed_out":
		return strings.ToLower(strings.TrimSpace(status))
	default:
		return "other"
	}
}

func sanitizeOutcome(outcome string) string {
	switch strings.ToLower(strings.TrimSpace(outcome)) {
	case "pending", "running", "completed", "failed", "skipped", "conditional", "retried", "cancelled", "timed_out":
		return strings.ToLower(strings.TrimSpace(outcome))
	default:
		return "other"
	}
}

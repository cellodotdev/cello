package metricsx

import (
	"context"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Collector names used as the `collector` label.
const (
	CollectorRuns  = "runs"
	CollectorQueue = "queue"
)

// CollectorMetrics records whether the periodic refreshes of snapshot metrics succeed, so that stale
// gauges are visible.
type CollectorMetrics struct {
	lastSuccess *prometheus.GaugeVec
	failures    *prometheus.CounterVec
}

// NewCollectorMetrics registers the collector health metrics in reg.
func NewCollectorMetrics(reg prometheus.Registerer) *CollectorMetrics {
	m := &CollectorMetrics{
		lastSuccess: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "cello_collector_last_success_timestamp_seconds",
			Help: "Unix time of the last successful refresh of a database-backed metric family.",
		}, []string{"collector"}),
		failures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cello_collector_failures_total",
			Help: "Failed refreshes of a database-backed metric family.",
		}, []string{"collector"}),
	}
	reg.MustRegister(m.lastSuccess, m.failures)
	return m
}

// Refresher runs one refresh function periodically. It is a controller-runtime Runnable that does not
// implement NeedLeaderElection, so once leader election is enabled only the leader exports the gauges.
type Refresher struct {
	metrics  *CollectorMetrics
	name     string
	interval time.Duration
	now      func() time.Time
	log      *slog.Logger
	refresh  func(ctx context.Context) error
}

// NewRefresher returns a Refresher that calls refresh every interval, recording the outcome under name.
func NewRefresher(cm *CollectorMetrics, name string, interval time.Duration, now func() time.Time, log *slog.Logger, refresh func(ctx context.Context) error) *Refresher {
	return &Refresher{metrics: cm, name: name, interval: interval, now: now, log: log, refresh: refresh}
}

// Refresh runs one pass. A failure is counted and logged; the previous samples stay in place.
func (r *Refresher) Refresh(ctx context.Context) {
	if err := r.refresh(ctx); err != nil {
		if ctx.Err() != nil {
			return
		}
		r.metrics.failures.WithLabelValues(r.name).Inc()
		r.log.ErrorContext(ctx, "metrics refresh failed", "collector", r.name, "error", err)
		return
	}
	r.metrics.lastSuccess.WithLabelValues(r.name).Set(float64(r.now().UnixNano()) / 1e9)
}

// Start refreshes at once and then every interval until ctx is done.
func (r *Refresher) Start(ctx context.Context) error {
	r.Refresh(ctx)
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			r.Refresh(ctx)
		}
	}
}

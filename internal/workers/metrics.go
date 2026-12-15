package workers

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/cellodotdev/cello/internal/platform/metricsx"
)

// Values of the `reason` label of cello_task_attempts_total.
const (
	attemptSucceeded      = "succeeded"
	attemptHandlerFailure = "handler_failure"
	attemptLostWorker     = "lost_worker"
	attemptTimeout        = "timeout"
)

// StatsReader reads the numbers behind the queue gauges. *Store implements it.
type StatsReader interface {
	QueueStats(ctx context.Context, namespace string) ([]QueueStat, error)
}

// Metrics records the task and queue metrics of ADR-0008. A nil *Metrics records nothing.
type Metrics struct {
	enqueued  *prometheus.CounterVec
	completed *prometheus.CounterVec
	queueWait *prometheus.HistogramVec
	execution *prometheus.HistogramVec
	attempts  *prometheus.CounterVec

	registrations   *prometheus.CounterVec
	deregistrations *prometheus.CounterVec
	expirations     *prometheus.CounterVec
	released        *prometheus.CounterVec
	pollsInFlight   prometheus.Gauge

	snapshot     *metricsx.Snapshot
	tasks        *prometheus.Desc
	oldestAge    *prometheus.Desc
	workers      *prometheus.Desc
	workerCap    *prometheus.Desc
	workerActive *prometheus.Desc
}

// NewMetrics registers the metrics in reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		enqueued: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cello_tasks_enqueued_total",
			Help: "Tasks put in the queue.",
		}, []string{"task_name"}),
		completed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cello_tasks_completed_total",
			Help: "Tasks that reached a final state (succeeded, failed, cancelled).",
		}, []string{"task_name", "status"}),
		queueWait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "cello_task_queue_wait_seconds",
			Help:    "Time from a task becoming claimable to a worker claiming it.",
			Buckets: []float64{0.01, 0.05, 0.25, 1, 5, 15, 60, 300, 900, 3600},
		}, []string{"task_name"}),
		execution: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "cello_task_execution_seconds",
			Help:    "Time from a task's assignment to the worker's result.",
			Buckets: []float64{0.05, 0.25, 1, 5, 15, 60, 300, 900, 3600},
		}, []string{"task_name"}),
		attempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cello_task_attempts_total",
			Help: "Counted deliveries by how they ended (succeeded, handler_failure, lost_worker, timeout).",
		}, []string{"task_name", "reason"}),
		registrations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cello_worker_registrations_total",
			Help: "Worker registrations; a worker that serves several task names counts under each.",
		}, []string{"task_name", "lifecycle"}),
		deregistrations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cello_worker_deregistrations_total",
			Help: "Workers that left on purpose (deregistered, or a single-task worker that reported its result).",
		}, []string{"task_name", "lifecycle"}),
		expirations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cello_worker_expirations_total",
			Help: "Workers removed because they stopped sending heartbeats.",
		}, []string{"task_name", "lifecycle"}),
		released: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cello_tasks_released_total",
			Help: "Assigned tasks taken back from a worker, by why (session_lost, deregistered, expired).",
		}, []string{"task_name", "reason"}),
		pollsInFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "cello_polls_in_flight",
			Help: "Poll requests currently held open by this replica.",
		}),
		tasks: prometheus.NewDesc("cello_tasks",
			"Open tasks by state (queued, assigned).", []string{"task_name", "state"}, nil),
		oldestAge: prometheus.NewDesc("cello_queue_oldest_queued_age_seconds",
			"Age of the oldest task that is claimable now; 0 when none is.", []string{"task_name"}, nil),
		workers: prometheus.NewDesc("cello_workers_registered",
			"Registered workers; a worker that serves several task names counts under each.", []string{"task_name"}, nil),
		workerCap: prometheus.NewDesc("cello_workers_capacity",
			"Sum of the capacity of the registered workers of the task name.", []string{"task_name"}, nil),
		workerActive: prometheus.NewDesc("cello_workers_active_tasks",
			"Tasks currently assigned for the task name.", []string{"task_name"}, nil),
	}
	m.snapshot = metricsx.NewSnapshot(m.tasks, m.oldestAge, m.workers, m.workerCap, m.workerActive)
	reg.MustRegister(m.enqueued, m.completed, m.queueWait, m.execution, m.attempts,
		m.registrations, m.deregistrations, m.expirations, m.released, m.pollsInFlight, m.snapshot)
	return m
}

func (m *Metrics) taskEnqueued(name string, n int) {
	if m == nil || n <= 0 {
		return
	}
	m.enqueued.WithLabelValues(name).Add(float64(n))
}

func (m *Metrics) taskClaimed(name string, wait time.Duration) {
	if m == nil {
		return
	}
	m.queueWait.WithLabelValues(name).Observe(wait.Seconds())
}

func (m *Metrics) taskExecuted(name string, d time.Duration) {
	if m == nil {
		return
	}
	m.execution.WithLabelValues(name).Observe(max(d, 0).Seconds())
}

func (m *Metrics) taskAttempt(name, reason string) {
	if m == nil {
		return
	}
	m.attempts.WithLabelValues(name, reason).Inc()
}

func (m *Metrics) taskCompleted(name, status string) {
	if m == nil {
		return
	}
	m.completed.WithLabelValues(name, status).Inc()
}

func (m *Metrics) workerRegistered(name, lifecycle string) {
	if m == nil {
		return
	}
	m.registrations.WithLabelValues(name, lifecycle).Inc()
}

func (m *Metrics) workerDeregistered(name, lifecycle string) {
	if m == nil {
		return
	}
	m.deregistrations.WithLabelValues(name, lifecycle).Inc()
}

func (m *Metrics) workerExpired(name, lifecycle string) {
	if m == nil {
		return
	}
	m.expirations.WithLabelValues(name, lifecycle).Inc()
}

func (m *Metrics) taskReleased(name, reason string) {
	if m == nil {
		return
	}
	m.released.WithLabelValues(name, reason).Inc()
}

func (m *Metrics) pollStarted() {
	if m == nil {
		return
	}
	m.pollsInFlight.Inc()
}

func (m *Metrics) pollEnded() {
	if m == nil {
		return
	}
	m.pollsInFlight.Dec()
}

// Refresh replaces the gauges read from the database. On an error the previous gauges stay.
func (m *Metrics) Refresh(ctx context.Context, r StatsReader) error {
	if m == nil {
		return nil
	}
	stats, err := r.QueueStats(ctx, "")
	if err != nil {
		return err
	}
	samples := make([]prometheus.Metric, 0, 6*len(stats))
	for _, st := range stats {
		samples = append(samples,
			prometheus.MustNewConstMetric(m.tasks, prometheus.GaugeValue, float64(st.Queued), st.TaskName, StateQueued),
			prometheus.MustNewConstMetric(m.tasks, prometheus.GaugeValue, float64(st.Assigned), st.TaskName, StateAssigned),
			prometheus.MustNewConstMetric(m.oldestAge, prometheus.GaugeValue, st.OldestQueuedAge.Seconds(), st.TaskName),
		)
		if st.Workers > 0 {
			samples = append(samples,
				prometheus.MustNewConstMetric(m.workers, prometheus.GaugeValue, float64(st.Workers), st.TaskName),
				prometheus.MustNewConstMetric(m.workerCap, prometheus.GaugeValue, float64(st.Capacity), st.TaskName),
				prometheus.MustNewConstMetric(m.workerActive, prometheus.GaugeValue, float64(st.Assigned), st.TaskName),
			)
		}
	}
	m.snapshot.Set(samples)
	return nil
}

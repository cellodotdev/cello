package pipelines

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/cellodotdev/cello/internal/platform/metricsx"
)

// How a run was started; the values of the `trigger` metric label.
const (
	TriggerSchedule = "schedule"
	TriggerAPI      = "api"
)

// Trigger tells how the run was started.
func (r Run) Trigger() string {
	if r.ScheduledAt != nil {
		return TriggerSchedule
	}
	return TriggerAPI
}

// StatsReader reads the numbers behind the schedule and run gauges. *Store implements it.
type StatsReader interface {
	PipelineStats(ctx context.Context) ([]PipelineStat, error)
}

// Metrics records the run and schedule metrics of ADR-0008. A nil *Metrics records nothing.
type Metrics struct {
	started  *prometheus.CounterVec
	finished *prometheus.CounterVec
	duration *prometheus.HistogramVec
	skipped  *prometheus.CounterVec

	scheduleDelay *prometheus.HistogramVec

	tickDuration prometheus.Histogram
	tickErrors   prometheus.Counter
	lastTick     prometheus.Gauge

	accepted *prometheus.GaugeVec

	snapshot      *metricsx.Snapshot
	running       *prometheus.Desc
	nextRun       *prometheus.Desc
	lastSuccess   *prometheus.Desc
	oldestRunning *prometheus.Desc

	// The autoscaler's gauges; its pass replaces the whole set.
	workerSnapshot    *metricsx.Snapshot
	replicasDesired   *prometheus.Desc
	replicasAvailable *prometheus.Desc
	replicasMax       *prometheus.Desc
	queuedTasks       *prometheus.Desc
}

// NewMetrics registers the metrics in reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	pipelineLabels := []string{"namespace", "pipeline"}
	m := &Metrics{
		started: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cello_runs_started_total",
			Help: "Runs started, by what started them (schedule or api).",
		}, []string{"namespace", "pipeline", "trigger"}),
		finished: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cello_runs_finished_total",
			Help: "Run endings by final state (succeeded, failed, cancelled).",
		}, []string{"namespace", "pipeline", "trigger", "state"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "cello_run_duration_seconds",
			Help:    "Time from the start of a run to its ending.",
			Buckets: []float64{1, 5, 15, 60, 300, 900, 1800, 3600, 7200, 14400},
		}, []string{"namespace", "pipeline", "state"}),
		skipped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cello_schedule_ticks_skipped_total",
			Help: "Schedule ticks consumed without a run because the previous run was still running.",
		}, pipelineLabels),
		scheduleDelay: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "cello_schedule_delay_seconds",
			Help:    "How late a scheduled run started: the time from its schedule tick to the engine starting it.",
			Buckets: []float64{0.5, 1, 2, 5, 10, 30, 60, 120, 300, 900},
		}, pipelineLabels),
		tickDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "cello_engine_tick_duration_seconds",
			Help:    "Duration of one engine pass (start due runs, advance running runs).",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
		}),
		tickErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "cello_engine_tick_errors_total",
			Help: "Errors the engine logged and left for the next pass to repeat.",
		}),
		lastTick: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "cello_engine_last_tick_timestamp_seconds",
			Help: "Unix time the engine last finished a pass; stops advancing when the engine is stuck or not the leader.",
		}),
		accepted: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "cello_pipeline_accepted",
			Help: "1 when the orchestrator accepted the pipeline's spec, 0 when it rejected it.",
		}, pipelineLabels),
		running: prometheus.NewDesc("cello_runs_running",
			"Runs currently running.", pipelineLabels, nil),
		nextRun: prometheus.NewDesc("cello_schedule_next_run_timestamp_seconds",
			"Unix time of the pipeline's next schedule tick; a value in the past means the tick is late.", pipelineLabels, nil),
		lastSuccess: prometheus.NewDesc("cello_pipeline_last_success_timestamp_seconds",
			"Unix time the pipeline's latest successful run finished.", pipelineLabels, nil),
		oldestRunning: prometheus.NewDesc("cello_runs_oldest_running_start_timestamp_seconds",
			"Unix time the pipeline's oldest running run started; absent when no run is running.", pipelineLabels, nil),
	}
	m.snapshot = metricsx.NewSnapshot(m.running, m.nextRun, m.lastSuccess, m.oldestRunning)
	stageLabels := []string{"namespace", "pipeline", "task_name"}
	m.replicasDesired = prometheus.NewDesc("cello_worker_replicas_desired",
		"Replicas the autoscaler set on the stage's managed worker Deployment.", stageLabels, nil)
	m.replicasAvailable = prometheus.NewDesc("cello_worker_replicas_available",
		"Available replicas of the stage's managed worker Deployment.", stageLabels, nil)
	m.replicasMax = prometheus.NewDesc("cello_worker_replicas_max",
		"Declared worker.replicas.max of the stage.", stageLabels, nil)
	m.queuedTasks = prometheus.NewDesc("cello_worker_queued_tasks",
		"Queued tasks of the stage's queue, as the autoscaler saw them.", stageLabels, nil)
	m.workerSnapshot = metricsx.NewSnapshot(m.replicasDesired, m.replicasAvailable, m.replicasMax, m.queuedTasks)
	reg.MustRegister(m.started, m.finished, m.duration, m.skipped, m.scheduleDelay, m.tickDuration, m.tickErrors, m.lastTick, m.accepted, m.snapshot, m.workerSnapshot)
	return m
}

// tickDone records one engine pass that took d and ended at at.
func (m *Metrics) tickDone(d time.Duration, at time.Time) {
	if m == nil {
		return
	}
	m.tickDuration.Observe(d.Seconds())
	m.lastTick.Set(unixSeconds(at))
}

func (m *Metrics) tickError() {
	if m == nil {
		return
	}
	m.tickErrors.Inc()
}

// pipelineAccepted records whether the orchestrator accepted the spec of the pipeline.
func (m *Metrics) pipelineAccepted(namespace, name string, accepted bool) {
	if m == nil {
		return
	}
	value := 0.0
	if accepted {
		value = 1
	}
	m.accepted.WithLabelValues(namespace, name).Set(value)
}

// pipelineDeleted drops the series of a pipeline that no longer exists.
func (m *Metrics) pipelineDeleted(namespace, name string) {
	if m == nil {
		return
	}
	m.accepted.DeleteLabelValues(namespace, name)
}

func (m *Metrics) runStarted(namespace, pipeline, trigger string) {
	if m == nil {
		return
	}
	m.started.WithLabelValues(namespace, pipeline, trigger).Inc()
}

// scheduleStarted records that a scheduled run started delay after its tick was due.
func (m *Metrics) scheduleStarted(namespace, pipeline string, delay time.Duration) {
	if m == nil {
		return
	}
	m.scheduleDelay.WithLabelValues(namespace, pipeline).Observe(max(delay, 0).Seconds())
}

func (m *Metrics) tickSkipped(namespace, pipeline string) {
	if m == nil {
		return
	}
	m.skipped.WithLabelValues(namespace, pipeline).Inc()
}

// runFinished counts the ending of run in state and observes its duration.
func (m *Metrics) runFinished(run Run, state string, finishedAt time.Time) {
	if m == nil {
		return
	}
	m.finished.WithLabelValues(run.Namespace, run.Name, run.Trigger(), state).Inc()
	if !run.StartedAt.IsZero() {
		m.duration.WithLabelValues(run.Namespace, run.Name, state).Observe(max(finishedAt.Sub(run.StartedAt), 0).Seconds())
	}
}

// workerReplicaSamples are the four gauges of one managed stage.
func (m *Metrics) workerReplicaSamples(namespace, pipeline, stage string, desired, available, maxReplicas int32, queued int) []prometheus.Metric {
	if m == nil {
		return nil
	}
	return []prometheus.Metric{
		prometheus.MustNewConstMetric(m.replicasDesired, prometheus.GaugeValue, float64(desired), namespace, pipeline, stage),
		prometheus.MustNewConstMetric(m.replicasAvailable, prometheus.GaugeValue, float64(available), namespace, pipeline, stage),
		prometheus.MustNewConstMetric(m.replicasMax, prometheus.GaugeValue, float64(maxReplicas), namespace, pipeline, stage),
		prometheus.MustNewConstMetric(m.queuedTasks, prometheus.GaugeValue, float64(queued), namespace, pipeline, stage),
	}
}

// setWorkerReplicas replaces the managed worker gauges.
func (m *Metrics) setWorkerReplicas(samples []prometheus.Metric) {
	if m == nil {
		return
	}
	m.workerSnapshot.Set(samples)
}

// Refresh replaces the gauges read from the database. On an error the previous gauges stay.
func (m *Metrics) Refresh(ctx context.Context, r StatsReader) error {
	if m == nil {
		return nil
	}
	stats, err := r.PipelineStats(ctx)
	if err != nil {
		return err
	}
	samples := make([]prometheus.Metric, 0, 4*len(stats))
	for _, st := range stats {
		samples = append(samples, prometheus.MustNewConstMetric(m.running, prometheus.GaugeValue, float64(st.Running), st.Namespace, st.Name))
		if st.NextRunAt != nil {
			samples = append(samples, prometheus.MustNewConstMetric(m.nextRun, prometheus.GaugeValue, unixSeconds(*st.NextRunAt), st.Namespace, st.Name))
		}
		if st.LastSuccessAt != nil {
			samples = append(samples, prometheus.MustNewConstMetric(m.lastSuccess, prometheus.GaugeValue, unixSeconds(*st.LastSuccessAt), st.Namespace, st.Name))
		}
		if st.OldestRunningAt != nil {
			samples = append(samples, prometheus.MustNewConstMetric(m.oldestRunning, prometheus.GaugeValue, unixSeconds(*st.OldestRunningAt), st.Namespace, st.Name))
		}
	}
	m.snapshot.Set(samples)
	return nil
}

func unixSeconds(t time.Time) float64 {
	return float64(t.UnixNano()) / 1e9
}

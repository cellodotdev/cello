package pipelines

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func newMetricsEngine(runs *fakeRuns, queue *fakeQueue, now time.Time, m *Metrics) *Engine {
	return NewEngine(EngineConfig{
		Runs: runs, Queue: queue, InlineLimit: 1 << 20, Interval: time.Second,
		Now: func() time.Time { return now }, Metrics: m, Log: slog.New(slog.DiscardHandler),
	})
}

func TestTickCountsScheduledRunStart(t *testing.T) {
	scheduled := time.Date(2026, 12, 5, 12, 3, 0, 0, time.UTC)
	spec := json.RawMessage(`{"schedule":"*/3 * * * *","stages":[]}`)
	due := []Pipeline{{ID: "p1", Namespace: "ns", Name: "n", Spec: spec, NextRunAt: &scheduled}}

	t.Run("run started", func(t *testing.T) {
		m := NewMetrics(prometheus.NewRegistry())
		runs := &fakeRuns{due: due, startID: "r1"}
		newMetricsEngine(runs, &fakeQueue{}, scheduled, m).Tick(t.Context())

		if got := testutil.ToFloat64(m.started.WithLabelValues("ns", "n", TriggerSchedule)); got != 1 {
			t.Errorf("cello_runs_started_total{trigger=schedule} = %v, want 1", got)
		}
		if got := testutil.ToFloat64(m.skipped.WithLabelValues("ns", "n")); got != 0 {
			t.Errorf("cello_schedule_ticks_skipped_total = %v, want 0", got)
		}
	})

	t.Run("tick consumed without a run", func(t *testing.T) {
		m := NewMetrics(prometheus.NewRegistry())
		runs := &fakeRuns{due: due} // StartRun returns ("", true)
		newMetricsEngine(runs, &fakeQueue{}, scheduled, m).Tick(t.Context())

		if got := testutil.ToFloat64(m.skipped.WithLabelValues("ns", "n")); got != 1 {
			t.Errorf("cello_schedule_ticks_skipped_total = %v, want 1", got)
		}
		if got := testutil.ToFloat64(m.started.WithLabelValues("ns", "n", TriggerSchedule)); got != 0 {
			t.Errorf("cello_runs_started_total = %v, want 0", got)
		}
	})
}

func TestTickObservesTheDelayOfAScheduledRun(t *testing.T) {
	scheduled := time.Date(2026, 12, 5, 12, 3, 0, 0, time.UTC)
	spec := json.RawMessage(`{"schedule":"*/3 * * * *","stages":[]}`)
	due := []Pipeline{{ID: "p1", Namespace: "ns", Name: "n", Spec: spec, NextRunAt: &scheduled}}
	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)
	// The engine passes at 12:03:07: the run starts 7 s after its tick.
	newMetricsEngine(&fakeRuns{due: due, startID: "r1"}, &fakeQueue{}, scheduled.Add(7*time.Second), m).Tick(t.Context())
	// A tick that is consumed without a run (the previous one is still running) did not start anything late.
	newMetricsEngine(&fakeRuns{due: due}, &fakeQueue{}, scheduled.Add(time.Hour), m).Tick(t.Context())

	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() != "cello_schedule_delay_seconds" {
			continue
		}
		if len(f.GetMetric()) != 1 {
			t.Fatalf("%d series, want 1", len(f.GetMetric()))
		}
		h := f.GetMetric()[0].GetHistogram()
		if h.GetSampleCount() != 1 || h.GetSampleSum() != 7 {
			t.Errorf("histogram has %d observations summing to %v, want one of 7 s", h.GetSampleCount(), h.GetSampleSum())
		}
		return
	}
	t.Error("cello_schedule_delay_seconds is not exported")
}

func TestTickCountsRunEnding(t *testing.T) {
	started := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	now := started.Add(90 * time.Second)
	run := Run{ID: "r1", Namespace: "default", Name: "p", Stages: discoveryStages[:1], StartedAt: started}
	queue := func(task testTask) *fakeQueue { return &fakeQueue{tasks: map[string][]testTask{"r1/0": {task}}} }

	t.Run("succeeded run is served in the exposition format", func(t *testing.T) {
		reg := prometheus.NewRegistry()
		m := NewMetrics(reg)
		newMetricsEngine(&fakeRuns{running: []Run{run}}, queue(succeeded(`[]`)), now, m).Tick(t.Context())

		rec := httptest.NewRecorder()
		promhttp.HandlerFor(reg, promhttp.HandlerOpts{}).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
		want := `cello_runs_finished_total{namespace="default",pipeline="p",state="succeeded",trigger="api"} 1`
		if !strings.Contains(rec.Body.String(), want) {
			t.Errorf("exposition lacks %q:\n%s", want, rec.Body)
		}
		if want := `cello_run_duration_seconds_bucket{namespace="default",pipeline="p",state="succeeded",le="300"} 1`; !strings.Contains(rec.Body.String(), want) {
			t.Errorf("exposition lacks %q", want)
		}
	})

	t.Run("a run that already ended is not counted", func(t *testing.T) {
		m := NewMetrics(prometheus.NewRegistry())
		runs := &fakeRuns{running: []Run{run}, finishMissed: true}
		q := queue(testTask{Failed: true, ErrorMessage: "boom"})
		newMetricsEngine(runs, q, now, m).Tick(t.Context())

		if got := testutil.CollectAndCount(m.finished); got != 0 {
			t.Errorf("cello_runs_finished_total series = %d, want 0", got)
		}
		if len(q.cancelled) != 0 {
			t.Errorf("cancelled = %v, want no task cancellation for a run someone else ended", q.cancelled)
		}
	})
}

type fakeStats struct {
	stats []PipelineStat
	err   error
}

func (f fakeStats) PipelineStats(context.Context) ([]PipelineStat, error) { return f.stats, f.err }

func TestRefreshKeepsGaugesOnError(t *testing.T) {
	m := NewMetrics(prometheus.NewRegistry())
	next := time.Unix(1_800_000_000, 0)
	if err := m.Refresh(t.Context(), fakeStats{stats: []PipelineStat{{Namespace: "ns", Name: "n", NextRunAt: &next, Running: 2}}}); err != nil {
		t.Fatal(err)
	}
	if err := m.Refresh(t.Context(), fakeStats{err: errors.New("db down")}); err == nil {
		t.Fatal("Refresh returned nil for a failing reader")
	}
	if got := testutil.CollectAndCount(m.snapshot); got != 2 {
		t.Errorf("snapshot series = %d, want the previous two (running, next run)", got)
	}
}

func TestRefreshExportsOldestRunningStart(t *testing.T) {
	m := NewMetrics(prometheus.NewRegistry())
	started := time.Unix(1_800_000_000, 0)
	err := m.Refresh(t.Context(), fakeStats{stats: []PipelineStat{
		{Namespace: "shop", Name: "orders", Running: 1, OldestRunningAt: &started},
		{Namespace: "shop", Name: "idle"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	want := `# HELP cello_runs_oldest_running_start_timestamp_seconds Unix time the pipeline's oldest running run started; absent when no run is running.
# TYPE cello_runs_oldest_running_start_timestamp_seconds gauge
cello_runs_oldest_running_start_timestamp_seconds{namespace="shop",pipeline="orders"} 1.8e+09
`
	if err := testutil.CollectAndCompare(m.snapshot, strings.NewReader(want), "cello_runs_oldest_running_start_timestamp_seconds"); err != nil {
		t.Error(err)
	}
}

func TestTriggerCountsAPIRunStartOnce(t *testing.T) {
	m := NewMetrics(prometheus.NewRegistry())
	trigger := func(created bool) {
		mux := http.NewServeMux()
		Routes(mux, Deps{Pipelines: &fakeLister{}, Runs: &fakeRunLister{}, Trigger: &fakeTrigger{run: emailRun(), created: created},
			MaxBodyBytes: 1 << 20, Metrics: m, Log: slog.New(slog.DiscardHandler)})
		req := httptest.NewRequestWithContext(asCluster(t), http.MethodPost, "/v1/pipelines/cello-dev/customer-email/runs", strings.NewReader(`{}`))
		mux.ServeHTTP(httptest.NewRecorder(), req)
	}
	trigger(true)
	trigger(false) // an idempotent repeat returns the existing run

	if got := testutil.ToFloat64(m.started.WithLabelValues("cello-dev", "customer-email", TriggerAPI)); got != 1 {
		t.Errorf("cello_runs_started_total{trigger=api} = %v, want 1", got)
	}
}

func TestCancelCountsRunEnding(t *testing.T) {
	const id = "11111111-1111-1111-1111-111111111111"
	m := NewMetrics(prometheus.NewRegistry())
	run := emailRun()
	run.State = RunCancelled
	run.FinishedAt = ptr(run.StartedAt.Add(30 * time.Second))
	mux := http.NewServeMux()
	Routes(mux, Deps{Pipelines: &fakeLister{}, Runs: &fakeRunLister{}, Trigger: &fakeTrigger{}, Control: fakeControl{run: run, cancelled: true},
		Tasks: &fakeRunTasks{}, MaxBodyBytes: 1 << 20, Metrics: m, Log: slog.New(slog.DiscardHandler)})
	mux.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(asCluster(t), http.MethodPost, "/v1/runs/"+id+"/cancel", nil))

	if got := testutil.ToFloat64(m.finished.WithLabelValues("cello-dev", "customer-email", TriggerAPI, RunCancelled)); got != 1 {
		t.Errorf("cello_runs_finished_total{state=cancelled} = %v, want 1", got)
	}
}

type failingRuns struct{ fakeRuns }

func (*failingRuns) DuePipelines(context.Context, time.Time) ([]Pipeline, error) {
	return nil, errors.New("db down")
}

func TestTickRecordsDurationAndLastTick(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	newMetricsEngine(&fakeRuns{}, &fakeQueue{}, now, m).Tick(t.Context())

	if got := testutil.CollectAndCount(m.tickDuration); got != 1 {
		t.Errorf("cello_engine_tick_duration_seconds series = %d, want 1", got)
	}
	if got, want := testutil.ToFloat64(m.lastTick), float64(now.Unix()); got != want {
		t.Errorf("cello_engine_last_tick_timestamp_seconds = %v, want %v", got, want)
	}
	if got := testutil.ToFloat64(m.tickErrors); got != 0 {
		t.Errorf("cello_engine_tick_errors_total = %v, want 0", got)
	}
}

func TestTickCountsErrors(t *testing.T) {
	m := NewMetrics(prometheus.NewRegistry())
	e := NewEngine(EngineConfig{Runs: &failingRuns{}, Queue: &fakeQueue{}, Interval: time.Second, Now: time.Now, Metrics: m, Log: slog.New(slog.DiscardHandler)})
	e.Tick(t.Context())

	if got := testutil.ToFloat64(m.tickErrors); got != 1 {
		t.Errorf("cello_engine_tick_errors_total = %v, want 1", got)
	}
}

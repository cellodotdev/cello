package workers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/cellodotdev/cello/internal/platform/logx"
)

// sample returns the value of the series name with exactly the given labels: the value of a counter or
// gauge, or the sample count of a histogram. ok is false when there is no such series.
func sample(t *testing.T, reg prometheus.Gatherer, name string, labels map[string]string) (value float64, ok bool) {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
	metrics:
		for _, m := range f.GetMetric() {
			if len(m.GetLabel()) != len(labels) {
				continue
			}
			for _, l := range m.GetLabel() {
				if labels[l.GetName()] != l.GetValue() {
					continue metrics
				}
			}
			switch {
			case m.GetHistogram() != nil:
				return float64(m.GetHistogram().GetSampleCount()), true
			case m.GetCounter() != nil:
				return m.GetCounter().GetValue(), true
			default:
				return m.GetGauge().GetValue(), true
			}
		}
	}
	return 0, false
}

// wantSample fails the test unless the series has the value want (absent counts as 0).
func wantSample(t *testing.T, reg prometheus.Gatherer, name string, labels map[string]string, want float64) {
	t.Helper()
	if got, _ := sample(t, reg, name, labels); got != want {
		t.Errorf("%s%v = %v, want %v", name, labels, got, want)
	}
}

func TestObserverSettledCountsAttemptsByReason(t *testing.T) {
	now := time.Date(2026, 12, 5, 12, 0, 10, 0, time.UTC)
	task := lockedTask{ID: "t1", Name: "send", Attempt: 1, AssignedAt: now.Add(-4 * time.Second)}
	tests := []struct {
		name   string
		result Result
		next   transition
		reason string // empty: no attempt is counted
		done   string // empty: the task did not end
	}{
		{"succeeded", Result{State: StateSucceeded}, transition{State: StateSucceeded}, "succeeded", "succeeded"},
		{"failed", Result{State: StateFailed}, transition{State: StateFailed}, "handler_failure", "failed"},
		{"failed and retried", Result{State: StateFailed}, transition{State: StateQueued}, "handler_failure", ""},
		{"counted retry", Result{State: ResultRetry}, transition{State: StateQueued}, "handler_failure", ""},
		{"timeout", Result{State: StateFailed, timedOut: true}, transition{State: StateFailed}, "timeout", "failed"},
		{"uncounted retry", Result{State: ResultRetry, Uncounted: true}, transition{State: StateQueued}, "", ""},
		{"pause stage", Result{State: ResultRetry, PauseStage: true}, transition{State: StateQueued}, "", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reg := prometheus.NewRegistry()
			Observer{Metrics: NewMetrics(reg)}.settled(t.Context(), task, tt.result, tt.next, now)

			for _, reason := range []string{"succeeded", "handler_failure", "lost_worker", "timeout"} {
				want := 0.0
				if reason == tt.reason {
					want = 1
				}
				wantSample(t, reg, "cello_task_attempts_total", map[string]string{"task_name": "send", "reason": reason}, want)
			}
			for _, status := range []string{"succeeded", "failed"} {
				want := 0.0
				if status == tt.done {
					want = 1
				}
				wantSample(t, reg, "cello_tasks_completed_total", map[string]string{"task_name": "send", "status": status}, want)
			}
			wantSample(t, reg, "cello_task_execution_seconds", map[string]string{"task_name": "send"}, 1)
		})
	}
}

func TestObserverReleased(t *testing.T) {
	released := []releasedTask{{ID: "t1", Name: "send", State: StateQueued}, {ID: "t2", Name: "send", State: StateFailed}}
	tests := []struct {
		reason       string
		wantLost     float64
		wantComplete float64
	}{
		{releaseSessionLost, 2, 1},
		{releaseExpired, 2, 1},
		{releaseDeregistered, 0, 1},
	}
	for _, tt := range tests {
		t.Run(tt.reason, func(t *testing.T) {
			reg := prometheus.NewRegistry()
			Observer{Metrics: NewMetrics(reg)}.released(t.Context(), tt.reason, released)

			wantSample(t, reg, "cello_task_attempts_total", map[string]string{"task_name": "send", "reason": "lost_worker"}, tt.wantLost)
			wantSample(t, reg, "cello_tasks_completed_total", map[string]string{"task_name": "send", "status": "failed"}, tt.wantComplete)
		})
	}
}

type fakeQueueStats struct {
	stats []QueueStat
	err   error
}

func (f fakeQueueStats) QueueStats(context.Context, string) ([]QueueStat, error) {
	return f.stats, f.err
}

func TestRefreshKeepsGaugesOnError(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)
	if err := m.Refresh(t.Context(), fakeQueueStats{stats: []QueueStat{{TaskName: "send", Queued: 3, Assigned: 1, OldestQueuedAge: 5 * time.Second}}}); err != nil {
		t.Fatal(err)
	}
	if err := m.Refresh(t.Context(), fakeQueueStats{err: errors.New("db down")}); err == nil {
		t.Fatal("Refresh returned nil for a failing reader")
	}

	wantSample(t, reg, "cello_tasks", map[string]string{"task_name": "send", "state": "queued"}, 3)
	wantSample(t, reg, "cello_queue_oldest_queued_age_seconds", map[string]string{"task_name": "send"}, 5)
	if got := testutil.CollectAndCount(m.snapshot); got != 3 {
		t.Errorf("snapshot series = %d, want 3", got)
	}
}

// jsonLines decodes every line the logger wrote.
func jsonLines(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for _, raw := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if raw == "" {
			continue
		}
		var line map[string]any
		if err := json.Unmarshal([]byte(raw), &line); err != nil {
			t.Fatalf("log line %q: %v", raw, err)
		}
		lines = append(lines, line)
	}
	return lines
}

func newTestObserver(buf *bytes.Buffer) Observer {
	return Observer{Log: slog.New(logx.NewHandler(slog.NewJSONHandler(buf, nil)))}
}

func TestObserverClaimedLogsCorrelationFields(t *testing.T) {
	var buf bytes.Buffer
	stage, batch := 1, 2
	task := Task{ID: "t1", Name: "send", Attempt: 2, WorkerID: "w1", RunID: "r1", Namespace: "ns", Pipeline: "p", StageIndex: &stage, BatchIndex: &batch}
	newTestObserver(&buf).claimed(t.Context(), []Task{task}, []time.Duration{time.Second})

	lines := jsonLines(t, &buf)
	if len(lines) != 1 {
		t.Fatalf("got %d log lines, want 1: %s", len(lines), buf.String())
	}
	want := map[string]any{
		"msg": "task claimed", "task_id": "t1", "task_name": "send", "worker_id": "w1", "attempt": float64(2),
		"run_id": "r1", "namespace": "ns", "pipeline": "p", "stage": "send", "stage_index": float64(1), "batch_index": float64(2),
	}
	for k, v := range want {
		if lines[0][k] != v {
			t.Errorf("%s = %v, want %v (line %v)", k, lines[0][k], v, lines[0])
		}
	}
}

var snakeCase = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

func TestObserverLogKeysAreSnakeCase(t *testing.T) {
	var buf bytes.Buffer
	o := newTestObserver(&buf)
	ctx := t.Context()
	stage := 0
	now := time.Now()
	locked := lockedTask{ID: "t1", Name: "send", Attempt: 1, AssignedAt: now.Add(-time.Second)}
	locked.RunID.V, locked.RunID.Valid = "r1", true
	locked.StageIndex.V, locked.StageIndex.Valid = stage, true

	o.registered(ctx, "w1", Registration{Name: "worker", TaskNames: []string{"send"}, Capacity: 2, Lifecycle: LifecycleLongRunning})
	o.claimed(ctx, []Task{{ID: "t1", Name: "send", Attempt: 1, WorkerID: "w1", RunID: "r1", StageIndex: &stage}}, []time.Duration{0})
	o.settled(ctx, locked, Result{State: StateFailed, ErrorMessage: "boom"}, transition{State: StateFailed}, now)
	o.released(ctx, releaseExpired, []releasedTask{{ID: "t1", Name: "send", State: StateQueued, WorkerID: "w1", RunID: "r1", StageIndex: &stage}})
	o.deregistered(ctx, removedWorker{ID: "w1", Name: "worker", TaskNames: []string{"send"}, Lifecycle: LifecycleLongRunning}, 1)
	o.expired(ctx, removedWorker{ID: "w2", Name: "worker", TaskNames: []string{"send"}, Lifecycle: LifecycleLongRunning})

	lines := jsonLines(t, &buf)
	if len(lines) != 6 {
		t.Fatalf("got %d log lines, want one per hook: %s", len(lines), buf.String())
	}
	for _, line := range lines {
		for key := range line {
			if !snakeCase.MatchString(key) {
				t.Errorf("log key %q of %q is not snake_case", key, line["msg"])
			}
		}
	}
}

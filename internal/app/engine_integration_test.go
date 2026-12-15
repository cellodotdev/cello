//go:build integration

package app

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/cellodotdev/cello/internal/pipelines"
	"github.com/cellodotdev/cello/internal/platform/authn"
	"github.com/cellodotdev/cello/internal/platform/database"
	"github.com/cellodotdev/cello/internal/platform/httpx"
	"github.com/cellodotdev/cello/internal/platform/objectstore"
	"github.com/cellodotdev/cello/internal/platform/tracing"
	"github.com/cellodotdev/cello/internal/workers"
)

const itestNamespace = "itest-app"

// harnessPrincipal is the credential of every HTTP call of the harness: the mux is served without the
// authentication middleware, so the tests put the principal in the context themselves.
var harnessPrincipal = authn.Principal{
	Username: "system:serviceaccount:cello-dev:default", Namespace: "cello-dev", ServiceAccount: "default",
	PodName: "itest-app-pod", PodUID: "itest-app",
	ClusterWide: true, PayloadReader: true, // the harness registers unscoped workers, queues bare tasks and reads their payloads
}

// fakeClock is a settable time source shared by the stores and the engine of a harness.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// recordedSpans is a SpanRecorder that keeps what it is given.
type recordedSpans struct {
	mu    sync.Mutex
	spans []tracing.Span
}

func (r *recordedSpans) Record(_ context.Context, s tracing.Span) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.spans = append(r.spans, s)
}

// named returns the recorded spans with the name, in recording order.
func (r *recordedSpans) named(name string) []tracing.Span {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []tracing.Span
	for _, s := range r.spans {
		if s.Name == name {
			out = append(out, s)
		}
	}
	return out
}

// harness wires the run engine to the task queue over a real database, as internal/app does,
// with one fake clock for all of them.
type harness struct {
	t      *testing.T
	ctx    context.Context
	db     *sql.DB
	clock  *fakeClock
	runs   *pipelines.Store
	queue  *workers.Store
	engine *pipelines.Engine
	mux    *http.ServeMux
	spans  *recordedSpans

	// handler serves the routes as the process does: through the request log and the HTTP metrics when the
	// harness has a registry; else it is mux.
	handler http.Handler
	metrics appMetrics // zero without a registry

	payloads pipelines.PayloadStore // nil without object storage
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	return newHarnessWith(t, harnessOptions{})
}

// harnessOptions are the optional parts of a harness.
type harnessOptions struct {
	objects  *memStore            // object storage: payloads over one MiB go by reference; nil switches the feature off
	log      *slog.Logger         // default: discard
	registry *prometheus.Registry // when set, the harness registers the metrics of the process in it and serves through them
}

func newHarnessWith(t *testing.T, o harnessOptions) *harness {
	t.Helper()
	var payloads pipelines.PayloadStore
	var taskPayloads workers.PayloadStore
	if o.objects != nil {
		payloads, taskPayloads = o.objects, o.objects
	}
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Fatal("DATABASE_URL is required for integration tests")
	}
	ctx := authn.WithPrincipal(t.Context(), harnessPrincipal)
	db, err := database.Open(ctx, url, database.Pool{MaxOpen: 20, MaxIdle: 10})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() }) // runs after the row cleanup below (LIFO)
	if err := database.Migrate(ctx, db, "up", io.Discard); err != nil {
		t.Fatal(err)
	}
	clean := func() {
		for _, q := range []string{
			`DELETE FROM pipelines WHERE namespace = '` + itestNamespace + `'`,
			`DELETE FROM workers WHERE name LIKE 'itest-app-%'`,
			`DELETE FROM stage_queues WHERE name LIKE 'itest-app-%'`,
			`DELETE FROM task_claims WHERE name LIKE 'itest-app-%'`,
		} {
			if _, err := db.ExecContext(context.Background(), q); err != nil {
				t.Fatal(err)
			}
		}
	}
	clean()
	t.Cleanup(clean)

	clock := &fakeClock{t: time.Now().Truncate(time.Millisecond)}
	runs := pipelines.NewStore(db, clock.Now)
	spans := &recordedSpans{}
	log := o.log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	var metrics appMetrics
	if o.registry != nil {
		metrics = newMetrics(o.registry, db)
	}
	queue := workers.NewStore(db, clock.Now, 3, workers.Observer{Metrics: metrics.Workers, Log: log, Spans: spans}, runEvents{store: runs})
	stages := stageQueue{store: queue}
	engine := pipelines.NewEngine(pipelines.EngineConfig{Runs: runs, Queue: stages, Payloads: payloads, InlineLimit: 1 << 20, Interval: time.Hour, Now: clock.Now, Metrics: metrics.Pipelines, Spans: spans, Log: log})
	mux := http.NewServeMux()
	pipelines.Routes(mux, pipelines.Deps{
		Pipelines: runs, Runs: runs, Trigger: runs, Control: runs, Tasks: stages, TaskReader: stages, Events: runs,
		MaxBodyBytes: 1 << 20, Payloads: payloads, MaxPayloadBytes: 16 << 20, Metrics: metrics.Pipelines, Spans: spans, Log: log,
	})
	workers.Routes(mux, workers.Deps{
		Registry: queue, Queue: queue, Waker: workers.NewWaker(), Timing: workers.Timing{HeartbeatInterval: 10 * time.Second, WorkerTimeout: 30 * time.Second, PollTimeout: time.Second, RecheckInterval: time.Second},
		MaxBodyBytes: 1 << 20, Payloads: taskPayloads, MaxPayloadBytes: 16 << 20, Metrics: metrics.Workers, Log: log,
	})
	var handler http.Handler = mux
	if o.registry != nil {
		handler = httpx.RequestLogger(log, metrics.HTTP.Middleware(mux))
	}
	return &harness{t: t, ctx: ctx, db: db, clock: clock, runs: runs, queue: queue, engine: engine, mux: mux, spans: spans, handler: handler, metrics: metrics, payloads: payloads}
}

// pipeline stores a pipeline named name with the given spec JSON.
func (h *harness) pipeline(name, specJSON string) {
	h.t.Helper()
	err := h.runs.Upsert(h.ctx, pipelines.Pipeline{
		UID: "33333333-3333-3333-3333-333333333333", Namespace: itestNamespace, Name: name, Generation: 1, Spec: json.RawMessage(specJSON),
	})
	if err != nil {
		h.t.Fatal(err)
	}
}

// trigger starts a run of the pipeline with input.
func (h *harness) trigger(name, input string) pipelines.Run {
	h.t.Helper()
	return h.triggerWith(name, pipelines.TriggerOptions{Input: json.RawMessage(input)})
}

// triggerWith starts a run of the pipeline with the options.
func (h *harness) triggerWith(name string, o pipelines.TriggerOptions) pipelines.Run {
	h.t.Helper()
	run, created, err := h.runs.TriggerRun(h.ctx, itestNamespace, name, o)
	if err != nil || !created {
		h.t.Fatalf("TriggerRun = %+v, %v, %v", run, created, err)
	}
	return run
}

// tick runs one engine pass.
func (h *harness) tick() { h.engine.Tick(h.ctx) }

func (h *harness) run(id string) pipelines.Run {
	h.t.Helper()
	run, err := h.runs.GetRun(h.ctx, id)
	if err != nil {
		h.t.Fatal(err)
	}
	return run
}

// register adds a worker for the task names and returns its id.
func (h *harness) register(capacity int, taskNames ...string) string {
	h.t.Helper()
	id, err := h.queue.Register(h.ctx, workers.Registration{
		Name: "itest-app-worker", TaskNames: taskNames, Capacity: capacity, Lifecycle: workers.LifecycleLongRunning,
		Principal: harnessPrincipal.Subject(),
	})
	if err != nil {
		h.t.Fatal(err)
	}
	return id
}

func (h *harness) claim(workerID string) []workers.Task {
	h.t.Helper()
	tasks, _, err := h.queue.Claim(h.ctx, workerID)
	if err != nil {
		h.t.Fatal(err)
	}
	return tasks
}

// work registers a worker for taskName, claims and completes tasks with handle until none is claimable,
// removes the worker and returns how many tasks it completed.
func (h *harness) work(taskName string, capacity int, handle func(workers.Task) workers.Result) int {
	h.t.Helper()
	id := h.register(capacity, taskName)
	defer func() {
		if err := h.queue.Deregister(h.ctx, id); err != nil {
			h.t.Error(err)
		}
	}()
	done := 0
	for {
		tasks := h.claim(id)
		if len(tasks) == 0 {
			return done
		}
		for _, task := range tasks {
			if err := h.queue.Complete(h.ctx, id, task.ID, handle(task)); err != nil {
				h.t.Fatal(err)
			}
			done++
		}
	}
}

func succeed(output string) workers.Result {
	return workers.Result{State: workers.StateSucceeded, Output: json.RawMessage(output)}
}

// taskStates counts the tasks of the run by state.
func (h *harness) taskStates(runID string) map[string]int {
	h.t.Helper()
	rows, err := h.db.QueryContext(h.ctx, `SELECT state, count(*) FROM tasks WHERE run_id = $1 GROUP BY state`, runID)
	if err != nil {
		h.t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var state string
		var n int
		if err := rows.Scan(&state, &n); err != nil {
			h.t.Fatal(err)
		}
		out[state] = n
	}
	if err := rows.Err(); err != nil {
		h.t.Fatal(err)
	}
	return out
}

// stages returns a spec JSON with the given stage objects.
func spec(stages ...string) string {
	return `{"stages":[` + strings.Join(stages, ",") + `]}`
}

func stage(name string, extra string) string {
	if extra != "" {
		extra = "," + extra
	}
	return fmt.Sprintf(`{"name":%q,"image":"x"%s}`, name, extra)
}

func (h *harness) post(path string) *httptest.ResponseRecorder {
	h.t.Helper()
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, httptest.NewRequestWithContext(h.ctx, http.MethodPost, path, nil))
	return rec
}

func TestCancelFanOut(t *testing.T) {
	h := newHarness(t)
	h.pipeline("cancel", spec(
		stage("itest-app-cancel-a", ""),
		stage("itest-app-cancel-b", `"fanOut":"PerAvailableWorker"`),
	))
	run := h.trigger("cancel", "null")

	h.tick()
	h.work("itest-app-cancel-a", 1, func(workers.Task) workers.Result { return succeed(`[1,2,3,4,5,6,7,8,9,10]`) })
	w := make([]string, 5)
	for i := range w {
		w[i] = h.register(1, "itest-app-cancel-b")
	}
	h.tick() // stage 1 done: advance, queue stage 2 with one batch per worker
	h.tick()
	if got := h.taskStates(run.ID); got[workers.StateQueued] != 5 || got[workers.StateSucceeded] != 1 {
		t.Fatalf("task states = %v, want 5 queued and the first stage succeeded", got)
	}
	first, second := h.claim(w[0]), h.claim(w[1])
	if len(first) != 1 || len(second) != 1 {
		t.Fatalf("claims = %d and %d tasks, want 1 each", len(first), len(second))
	}

	rec := h.post("/v1/runs/" + run.ID + "/cancel")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"state":"cancelled"`) {
		t.Fatalf("cancel = %d %s", rec.Code, rec.Body)
	}
	if got := h.taskStates(run.ID); got[workers.StateQueued] != 0 || got[workers.StateAssigned] != 0 || got[workers.StateCancelled] != 5 {
		t.Fatalf("task states after cancel = %v, want the five stage-2 tasks cancelled", got)
	}

	stop, err := h.queue.Heartbeat(h.ctx, w[0], []string{first[0].ID}, time.Hour)
	if err != nil || len(stop) != 1 || stop[0] != first[0].ID {
		t.Fatalf("Heartbeat = %v, %v; want the claimed task in the stop list", stop, err)
	}
	if err := h.queue.Complete(h.ctx, w[0], first[0].ID, succeed(`[]`)); !errors.Is(err, workers.ErrTaskNotAssigned) {
		t.Fatalf("Complete of cancelled task = %v, want ErrTaskNotAssigned", err)
	}
	h.tick()
	if got := h.run(run.ID); got.State != pipelines.RunCancelled {
		t.Fatalf("run state = %s, want cancelled", got.State)
	}
}

func TestRunPriorityOrdersTasksAcrossRuns(t *testing.T) {
	h := newHarness(t)
	h.pipeline("prio", spec(stage("itest-app-prio", "")))
	normal := h.trigger("prio", `"normal"`)
	urgent := h.triggerWith("prio", pipelines.TriggerOptions{Input: json.RawMessage(`"urgent"`), Priority: 10})
	if urgent.Priority != 10 || normal.Priority != 0 {
		t.Fatalf("run priorities = %d and %d, want 10 and 0", urgent.Priority, normal.Priority)
	}
	h.tick()

	w := h.register(1, "itest-app-prio")
	first := h.claim(w)
	if len(first) != 1 || first[0].RunID != urgent.ID || first[0].Priority != 10 {
		t.Fatalf("first claim = %+v, want the task of the priority-10 run", first)
	}
}

func TestRunTimeout(t *testing.T) {
	h := newHarness(t)
	h.pipeline("timeout", `{"runTimeout":"1m","stages":[`+stage("itest-app-timeout-a", "")+`,`+stage("itest-app-timeout-b", `"fanOut":"PerAvailableWorker"`)+`]}`)
	run := h.trigger("timeout", "null")
	if run.State != pipelines.RunRunning {
		t.Fatalf("run state = %s", run.State)
	}

	h.tick()
	h.work("itest-app-timeout-a", 1, func(workers.Task) workers.Result { return succeed(`[1,2]`) })
	w1 := h.register(1, "itest-app-timeout-b")
	h.register(1, "itest-app-timeout-b")
	h.tick()
	h.tick()
	if len(h.claim(w1)) != 1 {
		t.Fatal("first worker claimed nothing")
	}
	if got := h.taskStates(run.ID); got[workers.StateAssigned] != 1 || got[workers.StateQueued] != 1 {
		t.Fatalf("task states = %v, want one assigned and one queued", got)
	}

	h.clock.Advance(time.Minute)
	h.tick()
	got := h.run(run.ID)
	if got.State != pipelines.RunFailed || got.ErrorMessage != "run timeout" {
		t.Fatalf("run = %s %q, want failed with run timeout", got.State, got.ErrorMessage)
	}
	if states := h.taskStates(run.ID); states[workers.StateQueued] != 0 || states[workers.StateAssigned] != 0 {
		t.Fatalf("task states = %v, want no queued or assigned task", states)
	}
}

// numbers returns the JSON array [0,1,...,n-1].
func numbers(n int) string {
	var b strings.Builder
	b.WriteByte('[')
	for i := range n {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprint(&b, i)
	}
	b.WriteByte(']')
	return b.String()
}

func TestFanOut10k(t *testing.T) {
	tests := []struct {
		name      string
		stage     string
		wantTasks int
		wantItems int // items in every task input
	}{
		{"one task per item", `"fanOut":"PerItem"`, 10000, 1},
		{"batches of 500", `"fanOut":"PerItem","batchSize":500`, 20, 500},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			h.pipeline("fan-out", spec(stage("itest-app-load", ""), stage("itest-app-score", tt.stage)))
			run := h.trigger("fan-out", "null")

			h.tick()
			h.work("itest-app-load", 1, func(workers.Task) workers.Result { return succeed(numbers(10000)) })
			h.tick() // stage 1 is done: advance and queue the fan-out stage
			var tasks, minItems, maxItems int
			err := h.db.QueryRowContext(h.ctx, `
				SELECT count(*), min(jsonb_array_length(input)), max(jsonb_array_length(input))
				FROM tasks WHERE run_id = $1 AND stage_index = 1`, run.ID).Scan(&tasks, &minItems, &maxItems)
			if err != nil {
				t.Fatal(err)
			}
			if tasks != tt.wantTasks || minItems != tt.wantItems || maxItems != tt.wantItems {
				t.Fatalf("stage 2 has %d tasks of %d..%d items, want %d tasks of %d items", tasks, minItems, maxItems, tt.wantTasks, tt.wantItems)
			}

			done := h.work("itest-app-score", 1024, func(workers.Task) workers.Result { return succeed(`"ok"`) })
			if done != tt.wantTasks {
				t.Fatalf("worker completed %d tasks, want %d", done, tt.wantTasks)
			}
			h.tick()
			if got := h.run(run.ID); got.State != pipelines.RunSucceeded {
				t.Fatalf("run = %s %q, want succeeded", got.State, got.ErrorMessage)
			}
		})
	}
}

func TestEmptyFanOutStillSucceeds(t *testing.T) {
	h := newHarness(t)
	h.pipeline("empty", spec(stage("itest-app-load", ""), stage("itest-app-score", `"fanOut":"PerItem"`), stage("itest-app-report", "")))
	run := h.trigger("empty", "null")

	h.tick()
	h.work("itest-app-load", 1, func(workers.Task) workers.Result { return succeed(`[]`) })
	h.tick()
	var inputs []string
	rows, err := h.db.QueryContext(h.ctx, `SELECT stage_index, input::text FROM tasks WHERE run_id = $1 AND stage_index > 0`, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var index int
		var input string
		if err := rows.Scan(&index, &input); err != nil {
			t.Fatal(err)
		}
		inputs = append(inputs, fmt.Sprintf("%d:%s", index, input))
	}
	if len(inputs) != 1 || inputs[0] != "2:[]" {
		t.Fatalf("tasks after the empty stage = %v, want only the report task with input []", inputs)
	}
	h.work("itest-app-report", 1, func(workers.Task) workers.Result { return succeed(`"done"`) })
	h.tick()
	if got := h.run(run.ID); got.State != pipelines.RunSucceeded {
		t.Fatalf("run = %s %q, want succeeded", got.State, got.ErrorMessage)
	}
}

// failInputs returns a handler that fails the task whose input is [n] for an n in failing and succeeds
// with the input's items otherwise.
func failInputs(failing ...int) func(workers.Task) workers.Result {
	return func(task workers.Task) workers.Result {
		var items []int
		if err := json.Unmarshal(task.Input, &items); err != nil || len(items) != 1 {
			return workers.Result{State: workers.StateFailed, ErrorMessage: "bad input " + string(task.Input), NonRetryable: true}
		}
		if slices.Contains(failing, items[0]) {
			return workers.Result{State: workers.StateFailed, ErrorMessage: fmt.Sprintf("item %d failed", items[0])}
		}
		return succeed(fmt.Sprint(items[0]))
	}
}

func TestContinueAfterPartialFailure(t *testing.T) {
	h := newHarness(t)
	h.pipeline("partial", spec(
		stage("itest-app-load", ""),
		stage("itest-app-score", `"fanOut":"PerItem","failurePolicy":"Continue"`),
		stage("itest-app-report", ""),
	))
	run := h.trigger("partial", "null")

	h.tick()
	h.work("itest-app-load", 1, func(workers.Task) workers.Result { return succeed(numbers(100)) })
	h.tick()
	if done := h.work("itest-app-score", 100, failInputs(10, 50, 90)); done != 100 {
		t.Fatalf("worker completed %d tasks, want 100", done)
	}
	h.tick()

	var reportInput []int
	h.work("itest-app-report", 1, func(task workers.Task) workers.Result {
		if err := json.Unmarshal(task.Input, &reportInput); err != nil {
			t.Errorf("report input %s: %v", task.Input, err)
		}
		return succeed(`"done"`)
	})
	if len(reportInput) != 97 || slices.Contains(reportInput, 50) || reportInput[0] != 0 || reportInput[96] != 99 {
		t.Fatalf("report input has %d outputs, want the 97 successful ones in batch order", len(reportInput))
	}
	h.tick()
	got := h.run(run.ID)
	if got.State != pipelines.RunSucceeded || got.FailedTasks != 3 || got.ErrorMessage != "" {
		t.Fatalf("run = %s %q failedTasks %d, want succeeded with failedTasks 3", got.State, got.ErrorMessage, got.FailedTasks)
	}
}

func TestMaxFailedPercentFailsRunAfterAllTasksFinish(t *testing.T) {
	h := newHarness(t)
	h.pipeline("limited", spec(
		stage("itest-app-load", ""),
		stage("itest-app-score", `"fanOut":"PerItem","failurePolicy":"Continue","maxFailedPercent":2`),
		stage("itest-app-report", ""),
	))
	run := h.trigger("limited", "null")

	h.tick()
	h.work("itest-app-load", 1, func(workers.Task) workers.Result { return succeed(numbers(100)) })
	h.tick()

	// Finish 99 tasks, the three failures among them: the run keeps waiting for the last one.
	w := h.register(99, "itest-app-score")
	handle := failInputs(0, 1, 2)
	for _, task := range h.claim(w) {
		if err := h.queue.Complete(h.ctx, w, task.ID, handle(task)); err != nil {
			t.Fatal(err)
		}
	}
	h.tick()
	if got := h.run(run.ID); got.State != pipelines.RunRunning {
		t.Fatalf("run = %s %q with one task still open, want running", got.State, got.ErrorMessage)
	}
	if done := h.work("itest-app-score", 1, handle); done != 1 {
		t.Fatalf("last worker completed %d tasks, want 1", done)
	}
	h.tick()
	got := h.run(run.ID)
	if got.State != pipelines.RunFailed || got.ErrorMessage != "stage itest-app-score: 3 of 100 tasks failed (limit 2%)" || got.FailedTasks != 3 {
		t.Fatalf("run = %s %q failedTasks %d", got.State, got.ErrorMessage, got.FailedTasks)
	}
}

func TestRetryFailedRunFromFailedStage(t *testing.T) {
	h := newHarness(t)
	h.pipeline("retry", spec(
		stage("itest-app-load", ""),
		stage("itest-app-score", `"fanOut":"PerItem"`),
		stage("itest-app-report", ""),
	))
	run := h.trigger("retry", "null")

	h.tick()
	h.work("itest-app-load", 1, func(workers.Task) workers.Result { return succeed(`[0,1,2,3]`) })
	h.tick()
	w := h.register(4, "itest-app-score")
	tasks := h.claim(w)
	if len(tasks) != 4 {
		t.Fatalf("claimed %d tasks, want 4", len(tasks))
	}
	handle := failInputs(2)
	for _, task := range tasks[:3] { // item 3 stays assigned
		if err := h.queue.Complete(h.ctx, w, task.ID, handle(task)); err != nil {
			t.Fatal(err)
		}
	}
	h.tick()
	failed := h.run(run.ID)
	if failed.State != pipelines.RunFailed || failed.StageIndex != 1 || failed.FailedTasks != 1 {
		t.Fatalf("run = %s stage %d failedTasks %d (%q), want failed in stage 1 with 1 failed task", failed.State, failed.StageIndex, failed.FailedTasks, failed.ErrorMessage)
	}
	if got := h.taskStates(run.ID); got[workers.StateSucceeded] != 3 || got[workers.StateFailed] != 1 || got[workers.StateCancelled] != 1 {
		t.Fatalf("task states = %v, want stage 1 succeeded, two stage-2 tasks succeeded, one failed, one cancelled", got)
	}

	rec := h.post("/v1/runs/" + run.ID + "/retry")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"state":"running"`) || !strings.Contains(rec.Body.String(), `"failedTasks":0`) {
		t.Fatalf("retry = %d %s", rec.Code, rec.Body)
	}
	rows, err := h.db.QueryContext(h.ctx, `SELECT stage_index, state, attempt FROM tasks WHERE run_id = $1 ORDER BY stage_index, batch_index`, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var stageIndex, attempt int
		var state string
		if err := rows.Scan(&stageIndex, &state, &attempt); err != nil {
			t.Fatal(err)
		}
		got = append(got, fmt.Sprintf("%d:%s:%d", stageIndex, state, attempt))
	}
	// Stage 1 untouched (attempt 1); of stage 2 only the failed and the cancelled task are queued again, with attempt 0.
	if want := []string{"0:succeeded:1", "1:succeeded:1", "1:succeeded:1", "1:queued:0", "1:queued:0"}; !slices.Equal(got, want) {
		t.Fatalf("tasks after retry = %v, want %v", got, want)
	}

	if done := h.work("itest-app-score", 4, succeedItems); done != 2 {
		t.Fatalf("worker completed %d tasks, want the 2 re-queued ones", done)
	}
	h.tick()
	h.work("itest-app-report", 1, func(workers.Task) workers.Result { return succeed(`"done"`) })
	h.tick()
	final := h.run(run.ID)
	if final.State != pipelines.RunSucceeded || final.FailedTasks != 0 || final.ErrorMessage != "" || final.FinishedAt == nil {
		t.Fatalf("run = %s %q failedTasks %d finishedAt %v, want succeeded and clean", final.State, final.ErrorMessage, final.FailedTasks, final.FinishedAt)
	}
}

// succeedItems succeeds every task with its first input item.
func succeedItems(task workers.Task) workers.Result { return failInputs()(task) }

func TestRetryRefusedWhileConcurrencyKeyIsRunning(t *testing.T) {
	h := newHarness(t)
	h.pipeline("keyed", spec(stage("itest-app-keyed", "")))
	input := json.RawMessage(`null`)
	first := h.triggerWith("keyed", pipelines.TriggerOptions{Input: input, ConcurrencyKey: "user-1"})
	h.tick()
	h.work("itest-app-keyed", 1, func(workers.Task) workers.Result {
		return workers.Result{State: workers.StateFailed, ErrorMessage: "boom"}
	})
	h.tick()
	if got := h.run(first.ID); got.State != pipelines.RunFailed {
		t.Fatalf("first run = %s, want failed", got.State)
	}
	second := h.triggerWith("keyed", pipelines.TriggerOptions{Input: input, ConcurrencyKey: "user-1"})
	if second.ID == first.ID {
		t.Fatal("a failed run still holds its concurrency key")
	}

	rec := h.post("/v1/runs/" + first.ID + "/retry")
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), `"code":"concurrency_key_active"`) {
		t.Fatalf("retry = %d %s, want 409 concurrency_key_active", rec.Code, rec.Body)
	}
	if got := h.run(first.ID); got.State != pipelines.RunFailed {
		t.Fatalf("first run = %s after the refused retry, want failed", got.State)
	}
	if states := h.taskStates(first.ID); states[workers.StateQueued] != 0 || states[workers.StateAssigned] != 0 {
		t.Fatalf("task states = %v, want the refused retry to leave no live task", states)
	}

	rec = h.post("/v1/runs/" + second.ID + "/retry")
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), `"code":"run_not_failed"`) {
		t.Fatalf("retry of a running run = %d %s, want 409 run_not_failed", rec.Code, rec.Body)
	}
}

// memStore is an in-memory object store.
type memStore struct {
	mu      sync.Mutex
	objects map[string][]byte
}

func newMemStore() *memStore { return &memStore{objects: map[string][]byte{}} }

func (m *memStore) Put(_ context.Context, key string, r io.Reader, _ int64) error {
	body, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects[key] = body
	return nil
}

func (m *memStore) Get(_ context.Context, key string) (io.ReadCloser, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	body, ok := m.objects[key]
	if !ok {
		return nil, 0, objectstore.ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(body)), int64(len(body)), nil
}

func (m *memStore) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, key)
	return nil
}

func (m *memStore) keys() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var keys []string
	for key := range m.objects {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

func TestLargeTriggerInputGoesByReference(t *testing.T) {
	objects := newMemStore()
	h := newHarnessWith(t, harnessOptions{objects: objects})
	h.pipeline("big", spec(stage("itest-app-big", "")))

	input := strings.Repeat("a", 2<<20)
	body := `{"input":"` + input + `"}`
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, httptest.NewRequestWithContext(h.ctx, http.MethodPost, "/v1/pipelines/"+itestNamespace+"/big/runs", strings.NewReader(body)))
	if rec.Code != http.StatusCreated {
		t.Fatalf("trigger = %d %.200s", rec.Code, rec.Body)
	}
	var run struct{ ID string }
	if err := json.Unmarshal(rec.Body.Bytes(), &run); err != nil {
		t.Fatal(err)
	}
	h.tick()

	w := h.register(1, "itest-app-big")
	tasks := h.claim(w)
	if len(tasks) != 1 || tasks[0].InputRef == "" || string(tasks[0].Input) != "null" {
		t.Fatalf("claimed %+v, want one task with inputRef and a null input", tasks)
	}
	if got := objects.keys(); len(got) != 1 || got[0] != tasks[0].InputRef || !strings.HasPrefix(got[0], "inputs/") {
		t.Fatalf("objects = %v, want only the trigger input %s", got, tasks[0].InputRef)
	}

	// The worker fetches the input through the orchestrator.
	getRec := httptest.NewRecorder()
	h.mux.ServeHTTP(getRec, httptest.NewRequestWithContext(h.ctx, http.MethodGet, "/v1/workers/"+w+"/tasks/"+tasks[0].ID+"/input", nil))
	if getRec.Code != http.StatusOK || getRec.Body.String() != `"`+input+`"` {
		t.Fatalf("GET input = %d, %d bytes", getRec.Code, getRec.Body.Len())
	}
}

func TestLargeFanInGoesByReference(t *testing.T) {
	objects := newMemStore()
	h := newHarnessWith(t, harnessOptions{objects: objects})
	h.pipeline("fan-in", spec(
		stage("itest-app-load", ""),
		stage("itest-app-score", `"fanOut":"PerItem"`),
		stage("itest-app-report", ""),
	))
	run := h.trigger("fan-in", "null")

	h.tick()
	h.work("itest-app-load", 1, func(workers.Task) workers.Result { return succeed(`[1,2,3]`) })
	h.tick()
	big := `"` + strings.Repeat("x", 600<<10) + `"`
	h.work("itest-app-score", 3, func(workers.Task) workers.Result { return succeed(big) })
	h.tick() // the three 600 KiB outputs combine into a 1.8 MiB fan-in input

	var inputRef sql.NullString
	var input string
	err := h.db.QueryRowContext(h.ctx, `SELECT input_ref, input::text FROM tasks WHERE run_id = $1 AND stage_index = 2`, run.ID).Scan(&inputRef, &input)
	if err != nil {
		t.Fatal(err)
	}
	wantKey := "runs/" + run.ID + "/2/0"
	if !inputRef.Valid || inputRef.String != wantKey || input != "null" {
		t.Fatalf("fan-in task input_ref = %v, input = %.20s; want %s and null", inputRef, input, wantKey)
	}
	if got := objects.keys(); !slices.Contains(got, wantKey) {
		t.Fatalf("objects = %v, want %s", got, wantKey)
	}
	stored, _, err := objects.Get(h.ctx, wantKey)
	if err != nil {
		t.Fatal(err)
	}
	defer stored.Close()
	var combined []string
	if err := json.NewDecoder(stored).Decode(&combined); err != nil || len(combined) != 3 {
		t.Fatalf("stored fan-in input has %d outputs, err %v; want 3", len(combined), err)
	}
}

func TestPruningDeletesPayloadObjects(t *testing.T) {
	objects := newMemStore()
	h := newHarnessWith(t, harnessOptions{objects: objects})
	h.pipeline("prune", spec(stage("itest-app-prune", "")))
	rec := httptest.NewRecorder()
	body := `{"input":"` + strings.Repeat("a", 2<<20) + `"}`
	h.mux.ServeHTTP(rec, httptest.NewRequestWithContext(h.ctx, http.MethodPost, "/v1/pipelines/"+itestNamespace+"/prune/runs", strings.NewReader(body)))
	var run struct{ ID string }
	if err := json.Unmarshal(rec.Body.Bytes(), &run); err != nil || rec.Code != http.StatusCreated {
		t.Fatalf("trigger = %d %.100s, %v", rec.Code, rec.Body, err)
	}
	h.tick()

	// The worker uploads its output by reference and finishes the run.
	w := h.register(1, "itest-app-prune")
	tasks := h.claim(w)
	if len(tasks) != 1 {
		t.Fatalf("claimed %d tasks", len(tasks))
	}
	out := `"` + strings.Repeat("o", 1<<10) + `"`
	putRec := httptest.NewRecorder()
	putReq := httptest.NewRequestWithContext(h.ctx, http.MethodPut, "/v1/workers/"+w+"/tasks/"+tasks[0].ID+"/output", strings.NewReader(out))
	putReq.ContentLength = int64(len(out))
	h.mux.ServeHTTP(putRec, putReq)
	if putRec.Code != http.StatusCreated {
		t.Fatalf("PUT output = %d %s", putRec.Code, putRec.Body)
	}
	if err := h.queue.Complete(h.ctx, w, tasks[0].ID, workers.Result{State: workers.StateSucceeded, OutputRef: "tasks/" + tasks[0].ID + "/output"}); err != nil {
		t.Fatal(err)
	}
	h.tick()
	if got := h.run(run.ID); got.State != pipelines.RunSucceeded {
		t.Fatalf("run = %s %q", got.State, got.ErrorMessage)
	}
	if got := objects.keys(); len(got) != 2 {
		t.Fatalf("objects = %v, want the input and the output", got)
	}

	if _, err := h.db.ExecContext(h.ctx, `UPDATE runs SET finished_at = now() - interval '8 days' WHERE id = $1`, run.ID); err != nil {
		t.Fatal(err)
	}
	pruner := pipelines.NewPruner(h.runs, stageQueue{store: h.queue}, h.payloads, 7*24*time.Hour, 20*time.Millisecond, 10, time.Now, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()
	go func() { _ = pruner.Start(ctx) }()
	deadline := time.Now().Add(10 * time.Second)
	for len(objects.keys()) > 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if got := objects.keys(); len(got) != 0 {
		t.Fatalf("objects after pruning = %v, want none", got)
	}
	if _, err := h.runs.GetRun(h.ctx, run.ID); !errors.Is(err, pipelines.ErrRunNotFound) {
		t.Fatalf("GetRun after pruning = %v, want ErrRunNotFound", err)
	}
}

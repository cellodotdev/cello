//go:build load

package app

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cellodotdev/cello/internal/pipelines"
	"github.com/cellodotdev/cello/internal/platform/authn"
	"github.com/cellodotdev/cello/internal/platform/database"
	"github.com/cellodotdev/cello/internal/workers"
)

// The load harness runs the run engine, the task queue and the HTTP routes in this process against a real Postgres, with
// simulated workers that speak the worker protocol over HTTP. It must have the database to itself: it starts its own engine
// and reaper, so a second orchestrator on the same database would compete with them. See docs/performance.md.

const loadNamespace = "load"

var loadPrincipal = authn.Principal{
	Username: "system:serviceaccount:cello-dev:load", Namespace: "cello-dev", ServiceAccount: "load",
	PodName: "load-pod", PodUID: "load", ClusterWide: true, PayloadReader: true,
}

func loadEnv(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func loadInt(t *testing.T, name string, def int) int {
	t.Helper()
	n, err := strconv.Atoi(loadEnv(name, strconv.Itoa(def)))
	if err != nil || n < 1 {
		t.Fatalf("%s must be a positive integer: %v", name, err)
	}
	return n
}

func loadDuration(t *testing.T, name string, def time.Duration) time.Duration {
	t.Helper()
	d, err := time.ParseDuration(loadEnv(name, def.String()))
	if err != nil || d <= 0 {
		t.Fatalf("%s must be a positive duration: %v", name, err)
	}
	return d
}

// loadConfig is the knobs of the harness (docs/performance.md lists them).
type loadConfig struct {
	fanoutTasks, workers, capacity, pipelines int
	taskDuration                              time.Duration
	schedulePeriod, soakDuration, soakSample  time.Duration
	retention, fanoutEvery                    time.Duration
	report                                    string
}

func newLoadConfig(t *testing.T) loadConfig {
	t.Helper()
	return loadConfig{
		fanoutTasks: loadInt(t, "CELLO_LOAD_FANOUT_TASKS", 10000), workers: loadInt(t, "CELLO_LOAD_WORKERS", 50),
		capacity: loadInt(t, "CELLO_LOAD_CAPACITY", 20), pipelines: loadInt(t, "CELLO_LOAD_PIPELINES", 100),
		taskDuration:   time.Duration(loadInt(t, "CELLO_LOAD_TASK_MS", 100)) * time.Millisecond,
		schedulePeriod: loadDuration(t, "CELLO_LOAD_SCHEDULE_PERIOD", 10*time.Minute),
		soakDuration:   loadDuration(t, "CELLO_LOAD_SOAK_DURATION", 24*time.Hour), soakSample: loadDuration(t, "CELLO_LOAD_SOAK_SAMPLE", time.Hour),
		retention: loadDuration(t, "CELLO_LOAD_RETENTION", time.Hour), fanoutEvery: loadDuration(t, "CELLO_LOAD_FANOUT_EVERY", 15*time.Minute),
		report: os.Getenv("CELLO_LOAD_REPORT"),
	}
}

// tickRecord is one engine pass.
type tickRecord struct {
	at       time.Time
	duration time.Duration
}

// tickLog collects the engine passes of the harness.
type tickLog struct {
	mu    sync.Mutex
	ticks []tickRecord
}

func (l *tickLog) add(r tickRecord) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ticks = append(l.ticks, r)
}

// since returns the passes that started at or after from.
func (l *tickLog) since(from time.Time) []tickRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []tickRecord
	for _, r := range l.ticks {
		if !r.at.Before(from) {
			out = append(out, r)
		}
	}
	return out
}

// percentile returns the p-th percentile (0 to 1) of the sorted values by nearest rank.
func percentile[T int64 | float64](sorted []T, p float64) T {
	if len(sorted) == 0 {
		return 0
	}
	i := int(p*float64(len(sorted))+0.999999) - 1
	return sorted[max(0, min(i, len(sorted)-1))]
}

// tickSummary formats the count, p50, p99 and max of the passes and lists those longer than limit (the engine interval):
// every one of them is a finding.
func tickSummary(ticks []tickRecord, from time.Time, limit time.Duration) (summary string, findings []string) {
	d := make([]int64, len(ticks))
	for i, r := range ticks {
		d[i] = int64(r.duration)
		if r.duration > limit {
			findings = append(findings, fmt.Sprintf("tick at +%s took %s", r.at.Sub(from).Round(time.Second), r.duration.Round(time.Millisecond)))
		}
	}
	slices.Sort(d)
	return fmt.Sprintf("%d ticks, p50 %s, p99 %s, max %s", len(d), time.Duration(percentile(d, 0.5)).Round(time.Microsecond),
		time.Duration(percentile(d, 0.99)).Round(time.Microsecond), time.Duration(percentile(d, 1)).Round(time.Microsecond)), findings
}

// loadStack is a running orchestrator core on a dedicated database.
type loadStack struct {
	t       *testing.T
	cfg     loadConfig
	ctx     context.Context
	db      *sql.DB
	runs    *pipelines.Store
	server  *httptest.Server
	client  *http.Client
	ticks   *tickLog
	timing  workers.Timing
	started time.Time
}

func newLoadStack(t *testing.T, cfg loadConfig, prune bool) *loadStack {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Fatal("DATABASE_URL is required")
	}
	ctx, cancel := context.WithCancel(authn.WithPrincipal(t.Context(), loadPrincipal))
	db, err := database.Open(ctx, url, database.Pool{MaxOpen: 40, MaxIdle: 20, StatementTimeout: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err := database.Migrate(ctx, db, "up", io.Discard); err != nil {
		t.Fatal(err)
	}
	var registered int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM workers`).Scan(&registered); err != nil {
		t.Fatal(err)
	}
	if registered > 0 {
		t.Fatal("load: the database has registered workers; use a dedicated database")
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM pipelines WHERE namespace = $1`, loadNamespace); err != nil {
		t.Fatal(err)
	}

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	runs := pipelines.NewStore(db, time.Now)
	queue := workers.NewStore(db, time.Now, 3, workers.Observer{Log: log}, runEvents{store: runs})
	stages := stageQueue{store: queue}
	timing := workers.Timing{HeartbeatInterval: 10 * time.Second, WorkerTimeout: 30 * time.Second, PollTimeout: 20 * time.Second, RecheckInterval: 5 * time.Second, SweepInterval: 5 * time.Second}
	engineInterval := time.Second
	engine := pipelines.NewEngine(pipelines.EngineConfig{Runs: runs, Queue: stages, InlineLimit: 1 << 20, Interval: engineInterval, Now: time.Now, Log: log})
	waker := workers.NewWaker()
	wake := make(chan struct{}, 1)
	taskListener := database.NewListener(url, workers.NotifyChannel, log, waker.Wake, nil)
	runListener := database.NewListener(url, workers.RunNotifyChannel, log, func() {
		select {
		case wake <- struct{}{}:
		default:
		}
	}, nil)

	mux := http.NewServeMux()
	pipelines.Routes(mux, pipelines.Deps{
		Pipelines: runs, Runs: runs, Trigger: runs, Control: runs, Tasks: stages, TaskReader: stages, Queues: stages, Events: runs,
		MaxBodyBytes: 1 << 20, MaxPayloadBytes: 16 << 20, Log: log,
	})
	workers.Routes(mux, workers.Deps{Registry: queue, Queue: queue, Waker: waker, Timing: timing, MaxBodyBytes: 1 << 20, MaxPayloadBytes: 16 << 20, Log: log})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mux.ServeHTTP(w, r.WithContext(authn.WithPrincipal(r.Context(), loadPrincipal)))
	}))
	s := &loadStack{
		t: t, cfg: cfg, ctx: ctx, db: db, runs: runs, server: server, ticks: &tickLog{}, timing: timing, started: time.Now(),
		client: &http.Client{Timeout: 60 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 200, MaxConnsPerHost: 0}},
	}

	var wg sync.WaitGroup
	wg.Go(func() { _ = taskListener.Run(ctx) })
	wg.Go(func() { _ = runListener.Run(ctx) })
	wg.Go(func() { _ = workers.NewReaper(queue, timing, 0, 100, time.Now, log).Start(ctx) })
	if prune {
		wg.Go(func() {
			_ = pipelines.NewPruner(runs, stages, nil, cfg.retention, time.Minute, 100, time.Now, log).Start(ctx)
		})
	}
	// The engine runs its passes here instead of in Start so that every pass is timed.
	wg.Go(func() {
		timer := time.NewTimer(engineInterval)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
			case <-wake:
			}
			at := time.Now()
			engine.Tick(ctx)
			s.ticks.add(tickRecord{at: at, duration: time.Since(at)})
			timer.Reset(engineInterval)
		}
	})
	t.Cleanup(func() {
		cancel()
		wg.Wait()
		server.Close()
		_ = db.Close()
	})
	return s
}

// do sends a request to the orchestrator.
func (s *loadStack) do(method, path string, body any) (int, []byte, error) {
	var rdr io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(s.ctx, method, s.server.URL+path, rdr)
	if err != nil {
		return 0, nil, err
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	return resp.StatusCode, raw, err
}

// startWorkers starts cfg.workers simulated workers for the task names. Each registers without a scope (so it claims every
// pipeline's tasks), polls while it has free capacity, sleeps cfg.taskDuration per task and reports success. The stage
// load-items outputs an array of n items, n being the "n" of its input; the other stages output {}. They deregister when
// the test ends, so that the next run finds the database without workers.
func (s *loadStack) startWorkers(taskNames []string) {
	s.t.Helper()
	var wg sync.WaitGroup
	for i := range s.cfg.workers {
		w := &simWorker{s: s, name: fmt.Sprintf("load-worker-%d", i), tasks: taskNames, capacity: s.cfg.capacity, active: map[string]bool{}}
		w.register()
		wg.Go(w.pollLoop)
		wg.Go(w.heartbeatLoop)
		s.t.Cleanup(func() {
			if status, _, err := s.deregister(w.id); err != nil || status != http.StatusNoContent {
				s.t.Logf("deregister %s = %d, %v", w.name, status, err)
			}
		})
	}
	s.t.Cleanup(func() {
		// The contexts end first (cleanups run last in, first out): the loops are already gone.
		wg.Wait()
	})
}

func (s *loadStack) deregister(id string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodDelete, s.server.URL+"/v1/workers/"+id, nil)
	if err != nil {
		return 0, nil, err
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, raw, nil
}

type simWorker struct {
	s        *loadStack
	name     string
	tasks    []string
	capacity int
	id       string

	inflight atomic.Int64
	mu       sync.Mutex
	active   map[string]bool
}

func (w *simWorker) register() {
	status, raw, err := w.s.do(http.MethodPost, "/v1/workers", map[string]any{"name": w.name, "tasks": w.tasks, "capacity": w.capacity})
	var out struct {
		WorkerID string `json:"workerId"`
	}
	if err != nil || status != http.StatusCreated || json.Unmarshal(raw, &out) != nil {
		w.s.t.Fatalf("register %s = %d %s, %v", w.name, status, raw, err)
	}
	w.id = out.WorkerID
}

func (w *simWorker) pollLoop() {
	for w.s.ctx.Err() == nil {
		if int(w.inflight.Load()) >= w.capacity {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		status, raw, err := w.s.do(http.MethodPost, "/v1/workers/"+w.id+"/poll", nil)
		if err != nil || status != http.StatusOK {
			time.Sleep(500 * time.Millisecond)
			continue
		}
		var out struct {
			Tasks []struct {
				ID    string          `json:"id"`
				Name  string          `json:"name"`
				Input json.RawMessage `json:"input"`
			} `json:"tasks"`
		}
		if json.Unmarshal(raw, &out) != nil {
			continue
		}
		for _, task := range out.Tasks {
			w.inflight.Add(1)
			w.mu.Lock()
			w.active[task.ID] = true
			w.mu.Unlock()
			go w.run(task.ID, task.Name, task.Input)
		}
	}
}

func (w *simWorker) run(taskID, name string, input json.RawMessage) {
	defer w.inflight.Add(-1)
	select {
	case <-time.After(w.s.cfg.taskDuration):
	case <-w.s.ctx.Done():
		return
	}
	var output any = map[string]any{}
	if name == "load-items" {
		var in struct {
			N int `json:"n"`
		}
		_ = json.Unmarshal(input, &in)
		items := make([]map[string]int, in.N)
		for i := range items {
			items[i] = map[string]int{"i": i}
		}
		output = items
	}
	status, raw, err := w.s.do(http.MethodPost, "/v1/workers/"+w.id+"/tasks/"+taskID+"/result", map[string]any{"status": "succeeded", "output": output})
	w.mu.Lock()
	delete(w.active, taskID)
	w.mu.Unlock()
	if w.s.ctx.Err() == nil && (err != nil || status != http.StatusNoContent) {
		w.s.t.Logf("result of %s = %d %s, %v", taskID, status, raw, err)
	}
}

func (w *simWorker) heartbeatLoop() {
	tick := time.NewTicker(w.s.timing.HeartbeatInterval)
	defer tick.Stop()
	for {
		select {
		case <-w.s.ctx.Done():
			return
		case <-tick.C:
		}
		w.mu.Lock()
		ids := make([]string, 0, len(w.active))
		for id := range w.active {
			ids = append(ids, id)
		}
		w.mu.Unlock()
		w.s.do(http.MethodPost, "/v1/workers/"+w.id+"/heartbeat", map[string]any{"activeTaskIds": ids})
	}
}

// pipeline stores a pipeline with the spec JSON in the load namespace. next is its first scheduled run.
func (s *loadStack) pipeline(name, spec string, next *time.Time) {
	s.t.Helper()
	err := s.runs.Upsert(s.ctx, pipelines.Pipeline{UID: "66666666-6666-6666-6666-666666666666", Namespace: loadNamespace, Name: name, Generation: 1, Spec: json.RawMessage(spec), NextRunAt: next})
	if err != nil {
		s.t.Fatal(err)
	}
}

// startFanOut triggers a run of load-fanout with n items and returns its id.
func (s *loadStack) startFanOut(n int) string {
	s.t.Helper()
	run, _, err := s.runs.TriggerRun(s.ctx, loadNamespace, "load-fanout", pipelines.TriggerOptions{Input: json.RawMessage(fmt.Sprintf(`{"n":%d}`, n))})
	if err != nil {
		s.t.Fatal(err)
	}
	return run.ID
}

func (s *loadStack) fanOutPipeline() {
	s.pipeline("load-fanout", `{"stages":[{"name":"load-items","image":"x"},{"name":"load-work","image":"x","fanOut":"PerItem","batchSize":1},{"name":"load-gather","image":"x"}]}`, nil)
}

// waitRunDone waits until the run is no longer running and returns its state.
func (s *loadStack) waitRunDone(id string, timeout time.Duration) string {
	s.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		run, err := s.runs.GetRun(s.ctx, id)
		if err != nil {
			s.t.Fatal(err)
		}
		if run.State != pipelines.RunRunning {
			return run.State
		}
		time.Sleep(time.Second)
	}
	s.t.Fatalf("run %s did not finish within %s", id, timeout)
	return ""
}

// report prints a line of the markdown report and appends it to CELLO_LOAD_REPORT.
func (s *loadStack) report(format string, args ...any) {
	s.t.Helper()
	line := fmt.Sprintf(format, args...)
	s.t.Log(line)
	if s.cfg.report == "" {
		return
	}
	f, err := os.OpenFile(s.cfg.report, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		s.t.Fatal(err)
	}
	defer f.Close()
	if _, err := fmt.Fprintln(f, line); err != nil {
		s.t.Fatal(err)
	}
}

func (s *loadStack) reportTicks(from time.Time) {
	s.t.Helper()
	summary, findings := tickSummary(s.ticks.since(from), from, time.Second)
	s.report("- engine: %s", summary)
	if len(findings) == 0 {
		s.report("- findings: none (no engine pass took longer than the 1 s interval)")
	}
	for _, f := range findings {
		s.report("- finding: %s", f)
	}
}

// TestLoadFanOut runs one pipeline of three stages whose middle stage fans out into CELLO_LOAD_FANOUT_TASKS tasks.
func TestLoadFanOut(t *testing.T) {
	cfg := newLoadConfig(t)
	s := newLoadStack(t, cfg, false)
	s.fanOutPipeline()
	s.startWorkers([]string{"load-items", "load-work", "load-gather"})

	from := time.Now()
	id := s.startFanOut(cfg.fanoutTasks)
	if state := s.waitRunDone(id, 30*time.Minute); state != pipelines.RunSucceeded {
		t.Fatalf("run ended %s, want succeeded", state)
	}

	var seconds float64
	var p50, p95, p99 float64
	if err := s.db.QueryRowContext(s.ctx, `SELECT extract(epoch FROM finished_at - started_at) FROM runs WHERE id = $1`, id).Scan(&seconds); err != nil {
		t.Fatal(err)
	}
	if err := s.db.QueryRowContext(s.ctx, `
		SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY w), percentile_cont(0.95) WITHIN GROUP (ORDER BY w), percentile_cont(0.99) WITHIN GROUP (ORDER BY w)
		FROM (SELECT extract(epoch FROM assigned_at - created_at) AS w FROM tasks WHERE run_id = $1 AND stage_index = 1) q`, id).Scan(&p50, &p95, &p99); err != nil {
		t.Fatal(err)
	}
	s.report("### Fan-out: %d tasks, %d workers of capacity %d, %s per task", cfg.fanoutTasks, cfg.workers, cfg.capacity, cfg.taskDuration)
	s.report("- run completed in %.1f s (%.0f tasks/s through the middle stage)", seconds, float64(cfg.fanoutTasks)/seconds)
	s.report("- queue wait of the %d fan-out tasks: p50 %.2f s, p95 %.2f s, p99 %.2f s", cfg.fanoutTasks, p50, p95, p99)
	s.reportTicks(from)
}

// scheduleWorkload creates cfg.pipelines pipelines on "* * * * *" with one stage each, due at the next minute.
func (s *loadStack) scheduleWorkload() {
	s.t.Helper()
	next := time.Now().Truncate(time.Minute).Add(time.Minute)
	for i := range s.cfg.pipelines {
		s.pipeline(fmt.Sprintf("load-sched-%d", i), `{"schedule":"* * * * *","stages":[{"name":"load-sched","image":"x"}]}`, &next)
	}
}

// scheduleStats reports the lateness of the scheduled runs started since from and how many finished.
func (s *loadStack) scheduleStats(from time.Time, period time.Duration) {
	s.t.Helper()
	var started, finished int
	var p50, p95, p99, maxLate float64
	err := s.db.QueryRowContext(s.ctx, `
		SELECT count(*), count(*) FILTER (WHERE r.state <> 'running'),
		  coalesce(percentile_cont(0.5) WITHIN GROUP (ORDER BY l), 0), coalesce(percentile_cont(0.95) WITHIN GROUP (ORDER BY l), 0),
		  coalesce(percentile_cont(0.99) WITHIN GROUP (ORDER BY l), 0), coalesce(max(l), 0)
		FROM (SELECT r.state, extract(epoch FROM r.started_at - r.scheduled_at) AS l
		      FROM runs r JOIN pipelines p ON p.id = r.pipeline_id
		      WHERE p.namespace = $1 AND p.name LIKE 'load-sched-%' AND r.scheduled_at IS NOT NULL AND r.started_at >= $2) r(state, l)`,
		loadNamespace, from).Scan(&started, &finished, &p50, &p95, &p99, &maxLate)
	if err != nil {
		s.t.Fatal(err)
	}
	s.report("- scheduled runs started: %d, finished: %d (%.1f per minute)", started, finished, float64(finished)/period.Minutes())
	s.report("- schedule lateness (started_at - scheduled_at): p50 %.2f s, p95 %.2f s, p99 %.2f s, max %.2f s", p50, p95, p99, maxLate)
}

// TestLoadSchedules starts CELLO_LOAD_PIPELINES scheduled pipelines and watches them for CELLO_LOAD_SCHEDULE_PERIOD.
func TestLoadSchedules(t *testing.T) {
	cfg := newLoadConfig(t)
	s := newLoadStack(t, cfg, false)
	s.startWorkers([]string{"load-sched"})
	from := time.Now()
	s.scheduleWorkload()
	select {
	case <-time.After(cfg.schedulePeriod):
	case <-s.ctx.Done():
	}
	s.report("### Schedules: %d pipelines on * * * * * for %s, %d workers of capacity %d", cfg.pipelines, cfg.schedulePeriod, cfg.workers, cfg.capacity)
	s.scheduleStats(from, cfg.schedulePeriod)
	s.reportTicks(from)
}

// TestLoadSoak runs the schedule workload and a fan-out every CELLO_LOAD_FANOUT_EVERY, with pruning at CELLO_LOAD_RETENTION,
// for CELLO_LOAD_SOAK_DURATION, and appends a row of table sizes and engine pass times every CELLO_LOAD_SOAK_SAMPLE.
func TestLoadSoak(t *testing.T) {
	if os.Getenv("CELLO_LOAD_SOAK") != "1" {
		t.Skip("set CELLO_LOAD_SOAK=1 (make test-soak) to run the soak")
	}
	cfg := newLoadConfig(t)
	s := newLoadStack(t, cfg, true)
	s.fanOutPipeline()
	s.startWorkers([]string{"load-items", "load-work", "load-gather", "load-sched"})
	start := time.Now()
	s.scheduleWorkload()

	s.report("### Soak: %d scheduled pipelines, a %d-task fan-out every %s, retention %s, %s", cfg.pipelines, cfg.fanoutTasks, cfg.fanoutEvery, cfg.retention, cfg.soakDuration)
	s.report("")
	s.report("| elapsed | runs | runs size | tasks | tasks size | engine p50 | engine p99 | engine max |")
	s.report("| --- | --- | --- | --- | --- | --- | --- | --- |")

	end := time.NewTimer(cfg.soakDuration)
	defer end.Stop()
	fanout := time.NewTicker(cfg.fanoutEvery)
	defer fanout.Stop()
	sample := time.NewTicker(cfg.soakSample)
	defer sample.Stop()
	windowStart := start
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-fanout.C:
			s.startFanOut(cfg.fanoutTasks)
		case <-sample.C:
			s.soakRow(start, windowStart)
			windowStart = time.Now()
		case <-end.C:
			s.soakRow(start, windowStart)
			return
		}
	}
}

func (s *loadStack) soakRow(start, windowStart time.Time) {
	s.t.Helper()
	var runs, tasks, runsSize, tasksSize int64
	err := s.db.QueryRowContext(s.ctx, `
		SELECT (SELECT count(*) FROM runs), pg_total_relation_size('runs'), (SELECT count(*) FROM tasks), pg_total_relation_size('tasks')`).
		Scan(&runs, &runsSize, &tasks, &tasksSize)
	if err != nil {
		s.t.Fatal(err)
	}
	d := make([]int64, 0)
	for _, r := range s.ticks.since(windowStart) {
		d = append(d, int64(r.duration))
	}
	slices.Sort(d)
	mib := func(n int64) string { return fmt.Sprintf("%.0f MiB", float64(n)/(1<<20)) }
	ms := func(n int64) string { return time.Duration(n).Round(time.Microsecond).String() }
	s.report("| %s | %d | %s | %d | %s | %s | %s | %s |", time.Since(start).Round(time.Minute), runs, mib(runsSize), tasks, mib(tasksSize),
		ms(percentile(d, 0.5)), ms(percentile(d, 0.99)), ms(percentile(d, 1)))
}

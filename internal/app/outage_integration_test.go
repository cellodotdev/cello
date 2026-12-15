//go:build integration

package app

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cellodotdev/cello/internal/health"
	"github.com/cellodotdev/cello/internal/pipelines"
	"github.com/cellodotdev/cello/internal/platform/authn"
	"github.com/cellodotdev/cello/internal/platform/database"
	"github.com/cellodotdev/cello/internal/workers"
)

const outageNamespace = "itest-outage"

// pgProxy forwards TCP connections to Postgres. Stopping it closes the listener and every open connection, which is
// what the orchestrator sees when Postgres stops: reset connections and refused connects. It stands in for a database
// restart without controlling the Postgres of the test environment (TestClusterPostgresRestart restarts the real one).
type pgProxy struct {
	t      *testing.T
	target string
	addr   string

	mu    sync.Mutex
	lis   net.Listener
	conns map[net.Conn]struct{}
}

func newPGProxy(t *testing.T, databaseURL string) *pgProxy {
	t.Helper()
	u, err := url.Parse(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	p := &pgProxy{t: t, target: u.Host, addr: "127.0.0.1:0", conns: map[net.Conn]struct{}{}}
	p.Start()
	t.Cleanup(p.Stop)
	return p
}

// URL is the database URL with the proxy's address in place of the server's.
func (p *pgProxy) URL(databaseURL string) string {
	u, err := url.Parse(databaseURL)
	if err != nil {
		p.t.Fatal(err)
	}
	u.Host = p.addr
	return u.String()
}

func (p *pgProxy) Start() {
	p.mu.Lock()
	defer p.mu.Unlock()
	lis, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", p.addr)
	if err != nil {
		p.t.Fatalf("proxy listen on %s: %v", p.addr, err)
	}
	p.lis, p.addr = lis, lis.Addr().String()
	go p.accept(lis)
}

func (p *pgProxy) accept(lis net.Listener) {
	for {
		client, err := lis.Accept()
		if err != nil {
			return
		}
		server, err := (&net.Dialer{Timeout: 2 * time.Second}).DialContext(context.Background(), "tcp", p.target)
		if err != nil {
			_ = client.Close()
			continue
		}
		p.mu.Lock()
		p.conns[client], p.conns[server] = struct{}{}, struct{}{}
		p.mu.Unlock()
		pipe := func(dst, src net.Conn) {
			_, _ = io.Copy(dst, src)
			_ = dst.Close()
			_ = src.Close()
			p.mu.Lock()
			delete(p.conns, dst)
			delete(p.conns, src)
			p.mu.Unlock()
		}
		go pipe(server, client)
		go pipe(client, server)
	}
}

// Stop closes the listener and every open connection.
func (p *pgProxy) Stop() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.lis != nil {
		_ = p.lis.Close()
		p.lis = nil
	}
	for c := range p.conns {
		_ = c.Close()
	}
}

// lockedBuffer is a log sink that several goroutines write to.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

type logLine struct {
	Time  time.Time `json:"time"`
	Level string    `json:"level"`
	Msg   string    `json:"msg"`
}

func (b *lockedBuffer) lines(t *testing.T) []logLine {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []logLine
	for _, raw := range strings.Split(strings.TrimSpace(b.buf.String()), "\n") {
		if raw == "" {
			continue
		}
		var l logLine
		if err := json.Unmarshal([]byte(raw), &l); err != nil {
			t.Fatalf("log line %q: %v", raw, err)
		}
		out = append(out, l)
	}
	return out
}

// outageStack is the orchestrator's moving parts, wired as internal/app does, with every database connection of the
// engine, reaper, listeners and routes going through the proxy; the clock is real.
type outageStack struct {
	t      *testing.T
	ctx    context.Context
	url    string // direct database URL
	proxy  *pgProxy
	runs   *pipelines.Store
	logs   *lockedBuffer
	server *httptest.Server
	client *http.Client
}

func newOutageStack(t *testing.T, engineInterval time.Duration) *outageStack {
	t.Helper()
	direct := os.Getenv("DATABASE_URL")
	if direct == "" {
		t.Fatal("DATABASE_URL is required for integration tests")
	}
	ctx, cancel := context.WithCancel(authn.WithPrincipal(t.Context(), harnessPrincipal))

	admin, err := database.Open(ctx, direct, database.Pool{MaxOpen: 4, MaxIdle: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := database.Migrate(ctx, admin, "up", io.Discard); err != nil {
		t.Fatal(err)
	}
	clean := func() {
		for _, q := range []string{
			`DELETE FROM pipelines WHERE namespace = '` + outageNamespace + `'`,
			`DELETE FROM workers WHERE name LIKE 'itest-outage-%'`,
			`DELETE FROM tasks WHERE name LIKE 'itest-outage-%'`,
			`DELETE FROM stage_queues WHERE name LIKE 'itest-outage-%'`,
			`DELETE FROM task_claims WHERE name LIKE 'itest-outage-%'`,
		} {
			if _, err := admin.ExecContext(context.Background(), q); err != nil {
				t.Error(err)
			}
		}
	}
	clean()
	t.Cleanup(func() { clean(); _ = admin.Close() })

	proxy := newPGProxy(t, direct)
	proxied := proxy.URL(direct)
	db, err := database.Open(ctx, proxied, database.Pool{MaxOpen: 20, MaxIdle: 10})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	logs := &lockedBuffer{}
	log := slog.New(slog.NewJSONHandler(logs, nil))
	runs := pipelines.NewStore(db, time.Now)
	queue := workers.NewStore(db, time.Now, 3, workers.Observer{Log: log}, runEvents{store: runs})
	stages := stageQueue{store: queue}
	timing := workers.Timing{HeartbeatInterval: time.Second, WorkerTimeout: 3 * time.Second, PollTimeout: 2 * time.Second, RecheckInterval: 500 * time.Millisecond, SweepInterval: 500 * time.Millisecond}
	engine := pipelines.NewEngine(pipelines.EngineConfig{Runs: runs, Queue: stages, InlineLimit: 1 << 20, Interval: engineInterval, Now: time.Now, Log: log})
	reaper := workers.NewReaper(queue, timing, 0, 10, time.Now, log)
	waker := workers.NewWaker()
	taskListener := database.NewListener(proxied, workers.NotifyChannel, log, waker.Wake, nil)
	runListener := database.NewListener(proxied, workers.RunNotifyChannel, log, engine.Wake, nil)
	schema, err := database.NewSchema(db)
	if err != nil {
		t.Fatal(err)
	}

	mux := http.NewServeMux()
	health.Routes(mux, []health.Check{health.Database(db), health.Listening("task_listener", taskListener), health.Schema(schema)}, log)
	pipelines.Routes(mux, pipelines.Deps{
		Pipelines: runs, Runs: runs, Trigger: runs, Control: runs, Tasks: stages, TaskReader: stages, Queues: stages, Events: runs,
		MaxBodyBytes: 1 << 20, MaxPayloadBytes: 16 << 20, Log: log,
	})
	workers.Routes(mux, workers.Deps{
		Registry: queue, Queue: queue, Waker: waker, Timing: timing, MaxBodyBytes: 1 << 20, MaxPayloadBytes: 16 << 20, Log: log,
	})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mux.ServeHTTP(w, r.WithContext(authn.WithPrincipal(r.Context(), harnessPrincipal)))
	}))

	var wg sync.WaitGroup
	for _, run := range []func(context.Context) error{engine.Start, reaper.Start, taskListener.Run, runListener.Run} {
		wg.Go(func() { _ = run(ctx) })
	}
	t.Cleanup(func() {
		cancel()
		server.Close()
		wg.Wait()
	})
	return &outageStack{t: t, ctx: ctx, url: direct, proxy: proxy, runs: runs, logs: logs, server: server, client: &http.Client{Timeout: 10 * time.Second}}
}

// call sends the request to the orchestrator and returns the status, header and body; status 0 means no response.
func (s *outageStack) call(method, path, body string) (int, http.Header, string) {
	s.t.Helper()
	req, err := http.NewRequestWithContext(s.ctx, method, s.server.URL+path, strings.NewReader(body))
	if err != nil {
		s.t.Fatal(err)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, nil, err.Error()
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, string(raw)
}

// register registers a worker and returns its id.
func (s *outageStack) register(name string, tasks ...string) string {
	s.t.Helper()
	body, _ := json.Marshal(map[string]any{"name": "itest-outage-" + name, "tasks": tasks, "capacity": 1})
	status, _, raw := s.call(http.MethodPost, "/v1/workers", string(body))
	var out struct {
		WorkerID string `json:"workerId"`
	}
	if status != http.StatusCreated || json.Unmarshal([]byte(raw), &out) != nil {
		s.t.Fatalf("register %s = %d %s", name, status, raw)
	}
	return out.WorkerID
}

// poll polls once and returns the ids of the tasks it was given and the status.
func (s *outageStack) poll(workerID string) ([]string, int, http.Header) {
	s.t.Helper()
	status, header, raw := s.call(http.MethodPost, "/v1/workers/"+workerID+"/poll", "")
	var out struct {
		Tasks []struct {
			ID string `json:"id"`
		} `json:"tasks"`
	}
	if status == http.StatusOK {
		_ = json.Unmarshal([]byte(raw), &out)
	}
	ids := make([]string, 0, len(out.Tasks))
	for _, task := range out.Tasks {
		ids = append(ids, task.ID)
	}
	return ids, status, header
}

// pollFor polls until a task arrives (a 503 or a failed request is retried after 500 ms) or the timeout passes.
func (s *outageStack) pollFor(workerID string, timeout time.Duration) (string, bool) {
	s.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) && s.ctx.Err() == nil {
		ids, status, _ := s.poll(workerID)
		if len(ids) > 0 {
			return ids[0], true
		}
		if status != http.StatusOK {
			time.Sleep(500 * time.Millisecond)
		}
	}
	return "", false
}

// heartbeats sends a heartbeat for the worker every second and ignores failures, as a worker does during an outage.
func (s *outageStack) heartbeats(workerID string, active ...string) {
	body, _ := json.Marshal(map[string]any{"activeTaskIds": append([]string{}, active...)})
	done := make(chan struct{})
	s.t.Cleanup(func() { close(done) })
	go func() {
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-done:
				return
			case <-s.ctx.Done():
				return
			case <-tick.C:
				s.call(http.MethodPost, "/v1/workers/"+workerID+"/heartbeat", string(body))
			}
		}
	}()
}

// waitFor polls cond every 100 ms until it holds or the timeout passes.
func (s *outageStack) waitFor(what string, timeout time.Duration, cond func() bool) {
	s.t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			s.t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (s *outageStack) readyz() int {
	status, _, _ := s.call(http.MethodGet, "/readyz", "")
	return status
}

// startRun stores a pipeline of the stages and starts a run of it.
func (s *outageStack) startRun(name string, stageNames ...string) string {
	s.t.Helper()
	stages := make([]string, len(stageNames))
	for i, n := range stageNames {
		stages[i] = stage(n, "")
	}
	err := s.runs.Upsert(s.ctx, pipelines.Pipeline{
		UID: "44444444-4444-4444-4444-444444444444", Namespace: outageNamespace, Name: name, Generation: 1, Spec: json.RawMessage(spec(stages...)),
	})
	if err != nil {
		s.t.Fatal(err)
	}
	run, created, err := s.runs.TriggerRun(s.ctx, outageNamespace, name, pipelines.TriggerOptions{Input: json.RawMessage(`null`)})
	if err != nil || !created {
		s.t.Fatalf("TriggerRun = %+v, %v, %v", run, created, err)
	}
	return run.ID
}

// stageCounts returns the queued and assigned task counts of the run's stage.
func (s *outageStack) stageCounts(runID string, stageIndex int) (queued, assigned int, ok bool) {
	status, _, raw := s.call(http.MethodGet, "/v1/runs/"+runID, "")
	var run struct {
		Stages []struct {
			Tasks struct{ Queued, Assigned int } `json:"tasks"`
		} `json:"stages"`
	}
	if status != http.StatusOK || json.Unmarshal([]byte(raw), &run) != nil || len(run.Stages) <= stageIndex {
		return 0, 0, false
	}
	return run.Stages[stageIndex].Tasks.Queued, run.Stages[stageIndex].Tasks.Assigned, true
}

func (s *outageStack) listsWorker(id string) bool {
	_, _, raw := s.call(http.MethodGet, "/v1/workers", "")
	return strings.Contains(raw, `"`+id+`"`)
}

// TestDatabaseOutageKeepsWorkersAndTasks stops Postgres (from the orchestrator's side) for four worker timeouts. The
// health check and the API answer 503, the engine and the reaper log a bounded number of lines, and once the database
// is back no worker has expired and no task has been given away.
func TestDatabaseOutageKeepsWorkersAndTasks(t *testing.T) {
	s := newOutageStack(t, 200*time.Millisecond)
	runID := s.startRun("outage", "itest-outage-a", "itest-outage-b")

	w1 := s.register("w1", "itest-outage-a")
	w2 := s.register("w2", "itest-outage-b")
	t1, ok := s.pollFor(w1, 10*time.Second)
	if !ok {
		t.Fatal("worker 1 was given no task")
	}
	s.heartbeats(w1, t1)
	s.heartbeats(w2)

	stop := time.Now()
	s.proxy.Stop()
	time.Sleep(time.Second)
	if got := s.readyz(); got != http.StatusServiceUnavailable {
		t.Errorf("/readyz during the outage = %d, want 503", got)
	}
	_, status, header := s.poll(w2)
	if status != http.StatusServiceUnavailable || header.Get("Retry-After") != "5" {
		t.Errorf("poll during the outage = %d with Retry-After %q, want 503 and 5", status, header.Get("Retry-After"))
	}
	if _, _, raw := s.call(http.MethodPost, "/v1/workers/"+w2+"/poll", ""); !strings.Contains(raw, `"code":"unavailable"`) {
		t.Errorf("poll during the outage = %s, want code unavailable", raw)
	}
	time.Sleep(12*time.Second - time.Since(stop))

	start := time.Now()
	s.proxy.Start()
	s.waitFor("/readyz to be 200 again", 5*time.Second, func() bool { return s.readyz() == http.StatusOK })
	t.Logf("readyz returned %s after the database did", time.Since(start).Round(100*time.Millisecond))

	time.Sleep(6 * time.Second) // twice the worker timeout
	for name, id := range map[string]string{"w1": w1, "w2": w2} {
		if !s.listsWorker(id) {
			t.Errorf("worker %s expired during the outage", name)
		}
	}
	if _, assigned, ok := s.stageCounts(runID, 0); !ok || assigned != 1 {
		t.Errorf("stage 0 has %d assigned tasks (ok %v), want the task still assigned", assigned, ok)
	}
	var attempt int
	if err := s.directQuery(`SELECT attempt FROM tasks WHERE id = $1`, t1).Scan(&attempt); err != nil || attempt != 1 {
		t.Errorf("task attempt = %d, %v; want 1", attempt, err)
	}
	if _, _, raw := s.call(http.MethodGet, "/v1/runs/"+runID+"/events", ""); strings.Contains(raw, "task_released") {
		t.Errorf("the run has a task_released event: %s", raw)
	}

	allowed := map[string]bool{"engine pass failed; backing off": true, "sweep failed; backing off": true, "readiness check failed": true}
	counts := map[string]int{}
	for _, l := range s.logs.lines(t) {
		if l.Time.Before(stop) || l.Time.After(start.Add(time.Second)) || l.Level != "ERROR" {
			continue
		}
		counts[l.Msg]++
		if !allowed[l.Msg] {
			t.Errorf("unexpected error line during the outage: %q", l.Msg)
		}
	}
	// Backoff of 0.2 s doubling over 12 s is at most 7 passes; of 0.5 s at most 5 sweeps.
	if n := counts["engine pass failed; backing off"]; n < 1 || n > 8 {
		t.Errorf("%d engine backoff lines, want 1 to 8", n)
	}
	if n := counts["sweep failed; backing off"]; n < 1 || n > 6 {
		t.Errorf("%d reaper backoff lines, want 1 to 6", n)
	}
}

func (s *outageStack) directQuery(query string, args ...any) *sql.Row {
	db, err := database.Open(s.ctx, s.url, database.Pool{MaxOpen: 1, MaxIdle: 1})
	if err != nil {
		s.t.Fatal(err)
	}
	s.t.Cleanup(func() { _ = db.Close() })
	return db.QueryRowContext(s.ctx, query, args...)
}

// TestListenReconnectWakesEngine completes a task and queues another while the orchestrator cannot reach Postgres. The
// notifications are lost with the connection; the reconnect wakes the engine (whose interval is an hour), held polls and
// the waiting worker, which catch up within seconds.
func TestListenReconnectWakesEngine(t *testing.T) {
	s := newOutageStack(t, time.Hour)
	runID := s.startRun("wake", "itest-outage-a", "itest-outage-b")

	w1 := s.register("w1", "itest-outage-a")
	w2 := s.register("w2", "itest-outage-b")
	w3 := s.register("w3", "itest-outage-c")
	t1, ok := s.pollFor(w1, 10*time.Second)
	if !ok {
		t.Fatal("worker 1 was given no task")
	}
	s.heartbeats(w1, t1)
	s.heartbeats(w2)
	s.heartbeats(w3)

	bare := make(chan string, 1)
	go func() {
		id, _ := s.pollFor(w3, time.Minute)
		bare <- id
	}()

	s.proxy.Stop()
	direct, err := database.Open(s.ctx, s.url, database.Pool{MaxOpen: 4, MaxIdle: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = direct.Close() })
	store := workers.NewStore(direct, time.Now, 3, workers.Observer{Log: slog.New(slog.DiscardHandler)}, runEvents{store: pipelines.NewStore(direct, time.Now)})
	if err := store.Complete(s.ctx, w1, t1, succeed(`{}`)); err != nil {
		t.Fatal(err)
	}
	bareTask, err := store.Enqueue(s.ctx, "itest-outage-c", json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}

	s.proxy.Start()
	s.waitFor("the second stage to be queued", 5*time.Second, func() bool {
		queued, _, ok := s.stageCounts(runID, 1)
		return ok && queued == 1
	})
	got, ok := s.pollFor(w2, 5*time.Second)
	if !ok {
		t.Fatal("the worker of the second stage was given no task within 5s")
	}
	if _, assigned, ok := s.stageCounts(runID, 1); !ok || assigned != 1 {
		t.Errorf("stage 1 has %d assigned tasks (ok %v) after worker 2 polled %s, want 1", assigned, ok, got)
	}
	select {
	case id := <-bare:
		if id != bareTask.ID {
			t.Errorf("worker 3 was given task %s, want the bare task %s", id, bareTask.ID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the bare task enqueued during the outage was not delivered within 5s of the reconnect")
	}
}

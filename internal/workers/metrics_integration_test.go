//go:build integration

package workers

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/cellodotdev/cello/internal/platform/database"
	"github.com/cellodotdev/cello/internal/platform/logx"
)

func TestStoreMetrics(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Fatal("DATABASE_URL is required for integration tests")
	}
	ctx := t.Context()
	db, err := database.Open(ctx, url, database.Pool{MaxOpen: 10, MaxIdle: 5})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := database.Migrate(ctx, db, "up", io.Discard); err != nil {
		t.Fatal(err)
	}
	clean := func() {
		for _, q := range []string{
			`DELETE FROM pipelines WHERE namespace LIKE 'itest-%'`,
			`DELETE FROM tasks WHERE name LIKE 'itest-%'`,
			`DELETE FROM workers WHERE name LIKE 'itest-%'`,
			`DELETE FROM stage_queues WHERE name LIKE 'itest-%'`,
			`DELETE FROM task_claims WHERE name LIKE 'itest-%'`,
		} {
			if _, err := db.ExecContext(context.Background(), q); err != nil {
				t.Fatal(err)
			}
		}
	}
	clean()
	t.Cleanup(clean)

	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)
	st := NewStore(db, time.Now, 3, Observer{Metrics: m}, noEvents{})
	const name = "itest-metrics"
	queued := map[string]string{"task_name": name, "state": "queued"}
	register := func(capacity int) string {
		t.Helper()
		id, err := st.Register(ctx, Registration{Name: "itest-worker", TaskNames: []string{name}, Capacity: capacity, Lifecycle: LifecycleLongRunning})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	enqueue := func() Task {
		t.Helper()
		task, err := st.Enqueue(ctx, name, json.RawMessage(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		return task
	}

	w := register(1)
	for range 3 {
		enqueue()
	}
	time.Sleep(20 * time.Millisecond)
	if err := m.Refresh(ctx, st); err != nil {
		t.Fatal(err)
	}
	wantSample(t, reg, "cello_tasks", queued, 3)
	wantSample(t, reg, "cello_tasks_enqueued_total", map[string]string{"task_name": name}, 3)
	if age, _ := sample(t, reg, "cello_queue_oldest_queued_age_seconds", map[string]string{"task_name": name}); age <= 0 {
		t.Errorf("cello_queue_oldest_queued_age_seconds = %v, want > 0", age)
	}

	claimed, _, err := st.Claim(ctx, w)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("Claim = %+v, %v; want one task", claimed, err)
	}
	if err := st.Complete(ctx, w, claimed[0].ID, Result{State: StateSucceeded, Output: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	wantSample(t, reg, "cello_tasks_completed_total", map[string]string{"task_name": name, "status": "succeeded"}, 1)
	wantSample(t, reg, "cello_task_queue_wait_seconds", map[string]string{"task_name": name}, 1)
	wantSample(t, reg, "cello_task_attempts_total", map[string]string{"task_name": name, "reason": "succeeded"}, 1)

	// A delivery the worker no longer reports is released by its heartbeat and counts as lost.
	claimed, _, err = st.Claim(ctx, w)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("second Claim = %+v, %v; want one task", claimed, err)
	}
	if _, err := st.Heartbeat(ctx, w, nil, -time.Second); err != nil {
		t.Fatal(err)
	}
	wantSample(t, reg, "cello_task_attempts_total", map[string]string{"task_name": name, "reason": "lost_worker"}, 1)

	var runID string
	err = db.QueryRowContext(ctx, `
		WITH p AS (
			INSERT INTO pipelines (uid, namespace, name, generation, spec)
			VALUES ('11111111-1111-1111-1111-111111111111', 'itest-metrics', 'p', 1, '{}')
			ON CONFLICT (namespace, name) DO UPDATE SET generation = 1 RETURNING id
		)
		INSERT INTO runs (pipeline_id, scheduled_at, stages)
		SELECT id, clock_timestamp(), '[]' FROM p RETURNING id`).Scan(&runID)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.EnqueueStage(ctx, StageBatch{RunID: runID, Name: name, Namespace: "itest-metrics", Pipeline: "p", Inputs: []Payload{{Inline: json.RawMessage(`1`)}, {Inline: json.RawMessage(`2`)}}}); err != nil {
		t.Fatal(err)
	}
	wantSample(t, reg, "cello_tasks_enqueued_total", map[string]string{"task_name": name}, 5)
	if err := st.CancelRunTasks(ctx, runID); err != nil {
		t.Fatal(err)
	}
	wantSample(t, reg, "cello_tasks_completed_total", map[string]string{"task_name": name, "status": "cancelled"}, 2)

	if err := st.Deregister(ctx, w); err != nil {
		t.Fatal(err)
	}
	wantBoundedLabels(t, reg)
}

var uuidPattern = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)

// wantBoundedLabels fails when a gathered series has a label that would grow with the number of tasks,
// workers or runs.
func wantBoundedLabels(t *testing.T, reg prometheus.Gatherer) {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				switch l.GetName() {
				case "task_id", "worker_id", "run_id":
					t.Errorf("%s has the unbounded label %s", f.GetName(), l.GetName())
				}
				if uuidPattern.MatchString(l.GetValue()) {
					t.Errorf("%s label %s=%q looks like an id", f.GetName(), l.GetName(), l.GetValue())
				}
			}
		}
	}
}

func TestStoreFleetMetrics(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Fatal("DATABASE_URL is required for integration tests")
	}
	ctx := t.Context()
	db, err := database.Open(ctx, url, database.Pool{MaxOpen: 10, MaxIdle: 5})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := database.Migrate(ctx, db, "up", io.Discard); err != nil {
		t.Fatal(err)
	}
	clean := func() {
		for _, q := range []string{
			`DELETE FROM tasks WHERE name LIKE 'itest-%'`,
			`DELETE FROM workers WHERE name LIKE 'itest-%'`,
		} {
			if _, err := db.ExecContext(context.Background(), q); err != nil {
				t.Fatal(err)
			}
		}
	}
	clean()
	t.Cleanup(clean)

	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)
	st := NewStore(db, time.Now, 3, Observer{Metrics: m}, noEvents{})
	const name = "itest-fleet"
	byName := map[string]string{"task_name": name}
	register := func(capacity int) string {
		t.Helper()
		id, err := st.Register(ctx, Registration{Name: "itest-worker", TaskNames: []string{name}, Capacity: capacity, Lifecycle: LifecycleLongRunning})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	refresh := func() {
		t.Helper()
		if err := m.Refresh(ctx, st); err != nil {
			t.Fatal(err)
		}
	}

	first, second := register(2), register(3)
	refresh()
	wantSample(t, reg, "cello_workers_registered", byName, 2)
	wantSample(t, reg, "cello_workers_capacity", byName, 5)
	wantSample(t, reg, "cello_workers_active_tasks", byName, 0)
	wantSample(t, reg, "cello_worker_registrations_total", map[string]string{"task_name": name, "lifecycle": LifecycleLongRunning}, 2)

	if _, err := st.Enqueue(ctx, name, json.RawMessage(`{}`)); err != nil {
		t.Fatal(err)
	}
	if claimed, _, err := st.Claim(ctx, first); err != nil || len(claimed) != 1 {
		t.Fatalf("Claim = %+v, %v; want one task", claimed, err)
	}
	refresh()
	wantSample(t, reg, "cello_workers_active_tasks", byName, 1)

	if err := st.Deregister(ctx, first); err != nil {
		t.Fatal(err)
	}
	refresh()
	wantSample(t, reg, "cello_workers_registered", byName, 1)
	wantSample(t, reg, "cello_workers_capacity", byName, 3)
	wantSample(t, reg, "cello_worker_deregistrations_total", map[string]string{"task_name": name, "lifecycle": LifecycleLongRunning}, 1)
	wantSample(t, reg, "cello_tasks_released_total", map[string]string{"task_name": name, "reason": "deregistered"}, 1)

	if _, err := db.ExecContext(ctx, `UPDATE workers SET last_seen_at = now() - interval '1 hour' WHERE id = $1`, second); err != nil {
		t.Fatal(err)
	}
	if n, err := st.ExpireWorkers(ctx, time.Minute); err != nil || n != 1 {
		t.Fatalf("ExpireWorkers = %d, %v; want 1", n, err)
	}
	wantSample(t, reg, "cello_worker_expirations_total", map[string]string{"task_name": name, "lifecycle": LifecycleLongRunning}, 1)
	refresh()
	if _, ok := sample(t, reg, "cello_workers_registered", byName); ok {
		t.Error("cello_workers_registered still has a series for a name without workers")
	}
	wantBoundedLabels(t, reg)
}

func TestStoreLogsLifecycleOnce(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Fatal("DATABASE_URL is required for integration tests")
	}
	ctx := t.Context()
	db, err := database.Open(ctx, url, database.Pool{MaxOpen: 10, MaxIdle: 5})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := database.Migrate(ctx, db, "up", io.Discard); err != nil {
		t.Fatal(err)
	}
	clean := func() {
		for _, q := range []string{
			`DELETE FROM tasks WHERE name LIKE 'itest-%'`,
			`DELETE FROM workers WHERE name LIKE 'itest-%'`,
		} {
			if _, err := db.ExecContext(context.Background(), q); err != nil {
				t.Fatal(err)
			}
		}
	}
	clean()
	t.Cleanup(clean)

	var buf bytes.Buffer
	st := NewStore(db, time.Now, 3, Observer{Log: slog.New(logx.NewHandler(slog.NewJSONHandler(&buf, nil)))}, noEvents{})
	const name = "itest-lifecycle"
	register := func() string {
		t.Helper()
		id, err := st.Register(ctx, Registration{Name: "itest-worker", TaskNames: []string{name}, Capacity: 1, Lifecycle: LifecycleLongRunning})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	claimOne := func(workerID string) Task {
		t.Helper()
		if _, err := st.Enqueue(ctx, name, json.RawMessage(`{}`)); err != nil {
			t.Fatal(err)
		}
		claimed, _, err := st.Claim(ctx, workerID)
		if err != nil || len(claimed) != 1 {
			t.Fatalf("Claim = %+v, %v; want one task", claimed, err)
		}
		return claimed[0]
	}

	first := register()
	done := claimOne(first)
	if err := st.Complete(ctx, first, done.ID, Result{State: StateSucceeded, Output: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	second := register()
	held := claimOne(second)
	if err := st.Deregister(ctx, second); err != nil {
		t.Fatal(err)
	}

	counts := map[string]int{}
	byMsg := map[string]map[string]any{}
	for _, raw := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		var line map[string]any
		if err := json.Unmarshal([]byte(raw), &line); err != nil {
			t.Fatalf("log line %q: %v", raw, err)
		}
		msg, _ := line["msg"].(string)
		counts[msg]++
		byMsg[msg] = line
	}
	want := map[string]int{"worker registered": 2, "task claimed": 2, "task reported": 1, "task released": 1, "worker deregistered": 1}
	for msg, n := range want {
		if counts[msg] != n {
			t.Errorf("%q logged %d times, want %d (all lines: %s)", msg, counts[msg], n, buf.String())
		}
	}
	if released := byMsg["task released"]; released["task_id"] != held.ID || released["worker_id"] != second || released["reason"] != "deregistered" {
		t.Errorf("task released line = %v, want task %s of worker %s released by deregistration", released, held.ID, second)
	}
	if reported := byMsg["task reported"]; reported["task_id"] != done.ID || reported["state"] != "succeeded" {
		t.Errorf("task reported line = %v, want task %s succeeded", reported, done.ID)
	}
}

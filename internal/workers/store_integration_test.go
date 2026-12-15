//go:build integration

package workers

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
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

	"github.com/jackc/pgx/v5"

	"github.com/cellodotdev/cello/internal/platform/authn"
	"github.com/cellodotdev/cello/internal/platform/database"
)

// noEvents drops run events: most tests of the queue do not look at them.
type noEvents struct{}

func (noEvents) Append(context.Context, *sql.Tx, time.Time, []RunEvent) error { return nil }

// pauseEnd returns when the pause of the bare-task queue of the task name ends; zero when it is not paused.
func pauseEnd(pauses []QueuePause, name string) time.Time {
	for _, p := range pauses {
		if p.Namespace == "" && p.Pipeline == "" && p.Name == name {
			return p.Until
		}
	}
	return time.Time{}
}

func TestStore(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Fatal("DATABASE_URL is required for integration tests")
	}
	ctx := authn.WithPrincipal(t.Context(), testPrincipal)
	db, err := database.Open(ctx, url, database.Pool{MaxOpen: 10, MaxIdle: 5})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() }) // runs after the row cleanup below (LIFO)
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

	st := NewStore(db, time.Now, 3, Observer{}, noEvents{})
	register := func(t *testing.T, tasks []string, capacity int, lifecycle string) string {
		t.Helper()
		id, err := st.Register(ctx, Registration{Name: "itest-worker", TaskNames: tasks, Capacity: capacity, Lifecycle: lifecycle, ProtocolVersion: Protocol11, Principal: testPrincipal.Subject()})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	enqueue := func(t *testing.T, name string) Task {
		t.Helper()
		task, err := st.Enqueue(ctx, name, json.RawMessage(`{"n":1}`))
		if err != nil {
			t.Fatal(err)
		}
		return task
	}
	claim := func(t *testing.T, workerID string) []Task {
		t.Helper()
		tasks, _, err := st.Claim(ctx, workerID)
		if err != nil {
			t.Fatal(err)
		}
		return tasks
	}
	state := func(t *testing.T, taskID string) Task {
		t.Helper()
		task, err := st.GetTask(ctx, taskID)
		if err != nil {
			t.Fatal(err)
		}
		return task
	}
	exec := func(t *testing.T, query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	newRun := func(t *testing.T) string {
		t.Helper()
		var runID string
		err := db.QueryRowContext(ctx, `
			WITH p AS (
				INSERT INTO pipelines (uid, namespace, name, generation, spec)
				VALUES ('11111111-1111-1111-1111-111111111111', 'itest-stage', 'p', 1, '{}')
				ON CONFLICT (namespace, name) DO UPDATE SET generation = 1 RETURNING id
			)
			INSERT INTO runs (pipeline_id, scheduled_at, stages)
			SELECT id, clock_timestamp(), '[]' FROM p RETURNING id`).Scan(&runID)
		if err != nil {
			t.Fatal(err)
		}
		return runID
	}
	succeed := Result{State: StateSucceeded, Output: json.RawMessage(`{"ok":true}`)}

	t.Run("claims oldest first within capacity", func(t *testing.T) {
		clean()
		w := register(t, []string{"itest-a"}, 1, LifecycleLongRunning)
		first := enqueue(t, "itest-a")
		second := enqueue(t, "itest-a")

		got := claim(t, w)
		if len(got) != 1 || got[0].ID != first.ID || got[0].Attempt != 1 || string(got[0].Input) != `{"n": 1}` {
			t.Fatalf("first claim = %+v", got)
		}
		if got := claim(t, w); len(got) != 0 {
			t.Fatalf("claim at capacity = %+v", got)
		}
		if err := st.Complete(ctx, w, first.ID, succeed); err != nil {
			t.Fatal(err)
		}
		done := state(t, first.ID)
		if done.State != StateSucceeded || string(done.Output) != `{"ok": true}` || done.FinishedAt == nil {
			t.Fatalf("completed task = %+v", done)
		}
		if got := claim(t, w); len(got) != 1 || got[0].ID != second.ID {
			t.Fatalf("second claim = %+v", got)
		}
	})

	t.Run("worker only claims registered task names", func(t *testing.T) {
		clean()
		w := register(t, []string{"itest-other"}, 1, LifecycleLongRunning)
		enqueue(t, "itest-a")
		if got := claim(t, w); len(got) != 0 {
			t.Fatalf("claim = %+v", got)
		}
	})

	t.Run("concurrent claims never share a task", func(t *testing.T) {
		clean()
		const total = 20
		for range total {
			enqueue(t, "itest-a")
		}
		workers := []string{
			register(t, []string{"itest-a"}, total, LifecycleLongRunning),
			register(t, []string{"itest-a"}, total, LifecycleLongRunning),
		}
		var mu sync.Mutex
		seen := map[string]int{}
		var wg sync.WaitGroup
		for _, w := range workers {
			wg.Go(func() {
				tasks, _, err := st.Claim(ctx, w)
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				defer mu.Unlock()
				for _, task := range tasks {
					seen[task.ID]++
				}
			})
		}
		wg.Wait()
		if len(seen) != total {
			t.Fatalf("claimed %d distinct tasks, want %d", len(seen), total)
		}
		for id, n := range seen {
			if n != 1 {
				t.Fatalf("task %s claimed %d times", id, n)
			}
		}
	})

	t.Run("complete requires the assigned worker once", func(t *testing.T) {
		clean()
		owner := register(t, []string{"itest-a"}, 1, LifecycleLongRunning)
		other := register(t, []string{"itest-a"}, 1, LifecycleLongRunning)
		task := enqueue(t, "itest-a")
		claim(t, owner)

		if err := st.Complete(ctx, other, task.ID, succeed); !errors.Is(err, ErrTaskNotAssigned) {
			t.Fatalf("complete by other worker = %v", err)
		}
		if err := st.Complete(ctx, owner, task.ID, Result{State: StateFailed, ErrorMessage: "boom"}); err != nil {
			t.Fatal(err)
		}
		if err := st.Complete(ctx, owner, task.ID, succeed); !errors.Is(err, ErrTaskNotAssigned) {
			t.Fatalf("second complete = %v", err)
		}
		got := state(t, task.ID)
		if got.State != StateFailed || got.ErrorMessage != "boom" || got.Output != nil {
			t.Fatalf("task = %+v", got)
		}
	})

	t.Run("heartbeat reconciles active tasks", func(t *testing.T) {
		clean()
		if _, err := st.Heartbeat(ctx, "00000000-0000-0000-0000-000000000000", nil, 0); !errors.Is(err, ErrWorkerNotFound) {
			t.Fatalf("unknown worker = %v", err)
		}
		w := register(t, []string{"itest-a"}, 1, LifecycleLongRunning)
		task := enqueue(t, "itest-a")
		claim(t, w)

		if stop, err := st.Heartbeat(ctx, w, []string{task.ID}, 0); err != nil || len(stop) != 0 {
			t.Fatalf("Heartbeat = %v, %v; want nothing to stop", stop, err)
		}
		if got := state(t, task.ID); got.State != StateAssigned {
			t.Fatalf("listed task state = %s", got.State)
		}
		if _, err := st.Heartbeat(ctx, w, nil, 0); err != nil {
			t.Fatal(err)
		}
		got := state(t, task.ID)
		if got.State != StateQueued || got.WorkerID != "" || got.AssignedAt != nil {
			t.Fatalf("released task = %+v", got)
		}
	})

	t.Run("deregister releases tasks", func(t *testing.T) {
		clean()
		w := register(t, []string{"itest-a"}, 1, LifecycleLongRunning)
		task := enqueue(t, "itest-a")
		claim(t, w)

		if err := st.Deregister(ctx, w); err != nil {
			t.Fatal(err)
		}
		if got := state(t, task.ID); got.State != StateQueued || got.Attempt != 0 {
			t.Fatalf("task = %+v, want queued with the delivery given back (attempt 0)", got)
		}
		if _, _, err := st.Claim(ctx, w); !errors.Is(err, ErrWorkerNotFound) {
			t.Fatalf("claim after deregister = %v", err)
		}
		if err := st.Deregister(ctx, w); err != nil {
			t.Fatalf("second deregister: %v", err)
		}
	})

	t.Run("drained worker finishes its task and claims no more", func(t *testing.T) {
		clean()
		w := register(t, []string{"itest-drain"}, 1, LifecycleLongRunning)
		inFlight, waiting := enqueue(t, "itest-drain"), enqueue(t, "itest-drain")
		if got := claim(t, w); len(got) != 1 || got[0].ID != inFlight.ID {
			t.Fatalf("claim = %+v", got)
		}
		if err := st.Drain(ctx, "00000000-0000-0000-0000-000000000000"); !errors.Is(err, ErrWorkerNotFound) {
			t.Fatalf("Drain of an unknown worker = %v", err)
		}
		if err := st.Drain(ctx, w); err != nil {
			t.Fatal(err)
		}
		if _, _, err := st.Claim(ctx, w); !errors.Is(err, ErrWorkerDraining) {
			t.Fatalf("Claim of a draining worker = %v, want ErrWorkerDraining", err)
		}
		all, err := st.ListWorkers(ctx, WorkerFilter{})
		if err != nil {
			t.Fatal(err)
		}
		for _, got := range all {
			if got.ID == w && !got.Draining {
				t.Fatalf("worker = %+v, want draining", got)
			}
		}
		if n, err := st.CountAvailableWorkers(ctx, "", "", "itest-drain"); err != nil || n != 0 {
			t.Fatalf("CountAvailableWorkers = %d, %v; want 0 for a draining worker", n, err)
		}

		// The in-flight task completes; a draining worker still counts as alive.
		if err := st.Complete(ctx, w, inFlight.ID, succeed); err != nil {
			t.Fatal(err)
		}
		if _, err := st.Heartbeat(ctx, w, nil, time.Hour); err != nil {
			t.Fatal(err)
		}
		other := register(t, []string{"itest-drain"}, 1, LifecycleLongRunning)
		if got := claim(t, other); len(got) != 1 || got[0].ID != waiting.ID {
			t.Fatalf("another worker claimed %+v, want the waiting task", got)
		}
	})

	t.Run("deregister gives the delivery back, a lost worker does not", func(t *testing.T) {
		clean()
		w := register(t, []string{"itest-a"}, 1, LifecycleLongRunning)
		task := enqueue(t, "itest-a")
		if got := claim(t, w); len(got) != 1 || got[0].Attempt != 1 {
			t.Fatalf("first claim = %+v", got)
		}
		if err := st.Deregister(ctx, w); err != nil {
			t.Fatal(err)
		}
		if got := state(t, task.ID); got.State != StateQueued || got.Attempt != 0 || got.WorkerID != "" || got.AssignedAt != nil {
			t.Fatalf("released task = %+v, want queued with the delivery given back", got)
		}
		again := register(t, []string{"itest-a"}, 1, LifecycleLongRunning)
		if got := claim(t, again); len(got) != 1 || got[0].Attempt != 1 {
			t.Fatalf("claim after a graceful deregister = %+v, want attempt 1", got)
		}

		// An expired worker's task counts the lost delivery: its next attempt is 2.
		exec(t, `UPDATE workers SET last_seen_at = now() - interval '1 hour' WHERE id = $1`, again)
		if n, err := st.ExpireWorkers(ctx, 30*time.Second); err != nil || n != 1 {
			t.Fatalf("ExpireWorkers = %d, %v", n, err)
		}
		third := register(t, []string{"itest-a"}, 1, LifecycleLongRunning)
		if got := claim(t, third); len(got) != 1 || got[0].Attempt != 2 {
			t.Fatalf("claim after an expired worker = %+v, want attempt 2", got)
		}
	})

	t.Run("expire removes stale workers and fails exhausted tasks", func(t *testing.T) {
		clean()
		stale := func(attempt int) Task {
			w := register(t, []string{"itest-a"}, 1, LifecycleLongRunning)
			task := enqueue(t, "itest-a")
			claim(t, w)
			if attempt > 0 {
				exec(t, `UPDATE tasks SET attempt = $2 WHERE id = $1`, task.ID, attempt)
			}
			exec(t, `UPDATE workers SET last_seen_at = now() - interval '1 hour' WHERE id = $1`, w)
			return task
		}

		retry := stale(0)
		n, err := st.ExpireWorkers(ctx, 30*time.Second)
		if err != nil || n != 1 {
			t.Fatalf("ExpireWorkers = %d, %v", n, err)
		}
		if got := state(t, retry.ID); got.State != StateQueued {
			t.Fatalf("state = %s", got.State)
		}

		clean()
		exhausted := stale(3)
		if _, err := st.ExpireWorkers(ctx, 30*time.Second); err != nil {
			t.Fatal(err)
		}
		got := state(t, exhausted.ID)
		if got.State != StateFailed || got.ErrorMessage != "worker lost" || got.FinishedAt == nil {
			t.Fatalf("exhausted task = %+v", got)
		}
	})

	t.Run("single-task worker is removed after its result", func(t *testing.T) {
		clean()
		w := register(t, []string{"itest-a"}, 1, LifecycleSingleTask)
		task := enqueue(t, "itest-a")
		claim(t, w)
		if err := st.Complete(ctx, w, task.ID, succeed); err != nil {
			t.Fatal(err)
		}
		if _, err := st.Heartbeat(ctx, w, nil, 0); !errors.Is(err, ErrWorkerNotFound) {
			t.Fatalf("heartbeat after result = %v", err)
		}
	})

	t.Run("list reports active tasks", func(t *testing.T) {
		clean()
		w := register(t, []string{"itest-a", "itest-b"}, 2, LifecycleLongRunning)
		enqueue(t, "itest-a")
		claim(t, w)

		all, err := st.ListWorkers(ctx, WorkerFilter{})
		if err != nil {
			t.Fatal(err)
		}
		for _, got := range all {
			if got.ID != w {
				continue
			}
			if got.ActiveTasks != 1 || got.Capacity != 2 || len(got.TaskNames) != 2 || got.TaskNames[1] != "itest-b" || got.ProtocolVersion != Protocol11 {
				t.Fatalf("worker = %+v", got)
			}
			return
		}
		t.Fatal("registered worker missing from ListWorkers")
	})

	t.Run("queue stats count open tasks and the fleet per task name", func(t *testing.T) {
		clean()
		w1 := register(t, []string{"itest-qs", "itest-qs-only"}, 1, LifecycleLongRunning)
		register(t, []string{"itest-qs"}, 2, LifecycleLongRunning)
		enqueue(t, "itest-qs")
		enqueue(t, "itest-qs")
		if got := claim(t, w1); len(got) != 1 {
			t.Fatalf("claim = %+v", got)
		}
		time.Sleep(50 * time.Millisecond) // the queued task must have a positive age

		stats, err := st.QueueStats(ctx, "")
		if err != nil {
			t.Fatal(err)
		}
		var ours []QueueStat
		for _, s := range stats {
			if strings.HasPrefix(s.TaskName, "itest-") {
				ours = append(ours, s)
			}
		}
		if len(ours) != 2 || ours[0].TaskName != "itest-qs" || ours[1].TaskName != "itest-qs-only" {
			t.Fatalf("stats = %+v, want itest-qs then itest-qs-only", ours)
		}
		if q := ours[0]; q.Queued != 1 || q.Assigned != 1 || q.OldestQueuedAge <= 0 || q.OldestQueuedAge > time.Minute || q.Workers != 2 || q.Capacity != 3 {
			t.Fatalf("itest-qs = %+v, want 1 queued, 1 assigned, a positive age, 2 workers, capacity 3", q)
		}
		if q := ours[1]; q.Queued != 0 || q.Assigned != 0 || q.OldestQueuedAge != 0 || q.Workers != 1 || q.Capacity != 1 {
			t.Fatalf("itest-qs-only = %+v, want only the worker", q)
		}
	})

	t.Run("list filters", func(t *testing.T) {
		clean()
		busy := register(t, []string{"itest-wf-a", "itest-wf-b"}, 1, LifecycleLongRunning)
		idle := register(t, []string{"itest-wf-b"}, 1, LifecycleSingleTask)
		draining := register(t, []string{"itest-wf-a"}, 2, LifecycleLongRunning)
		enqueue(t, "itest-wf-a")
		if got := claim(t, busy); len(got) != 1 {
			t.Fatalf("claim = %+v", got)
		}
		if err := st.Drain(ctx, draining); err != nil {
			t.Fatal(err)
		}
		mine := map[string]string{busy: "busy", idle: "idle", draining: "draining"}
		list := func(f WorkerFilter) []string {
			t.Helper()
			all, err := st.ListWorkers(ctx, f)
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, w := range all {
				if name, ok := mine[w.ID]; ok {
					names = append(names, name)
				}
			}
			return names
		}
		yes, no := true, false
		for name, c := range map[string]struct {
			filter WorkerFilter
			want   []string
		}{
			"no filter":                     {WorkerFilter{}, []string{"busy", "idle", "draining"}},
			"task name a":                   {WorkerFilter{TaskName: "itest-wf-a"}, []string{"busy", "draining"}},
			"task name b":                   {WorkerFilter{TaskName: "itest-wf-b"}, []string{"busy", "idle"}},
			"unknown task name":             {WorkerFilter{TaskName: "itest-wf-none"}, nil},
			"lifecycle single-task":         {WorkerFilter{Lifecycle: LifecycleSingleTask}, []string{"idle"}},
			"lifecycle long-running":        {WorkerFilter{Lifecycle: LifecycleLongRunning}, []string{"busy", "draining"}},
			"available":                     {WorkerFilter{Available: &yes}, []string{"idle"}},
			"unavailable":                   {WorkerFilter{Available: &no}, []string{"busy", "draining"}},
			"all three, unavailable":        {WorkerFilter{TaskName: "itest-wf-a", Lifecycle: LifecycleLongRunning, Available: &no}, []string{"busy", "draining"}},
			"all three, available":          {WorkerFilter{TaskName: "itest-wf-a", Lifecycle: LifecycleLongRunning, Available: &yes}, nil},
			"task name, lifecycle, ready":   {WorkerFilter{TaskName: "itest-wf-b", Lifecycle: LifecycleSingleTask, Available: &yes}, []string{"idle"}},
			"task name and lifecycle clash": {WorkerFilter{TaskName: "itest-wf-a", Lifecycle: LifecycleSingleTask}, nil},
		} {
			if got := list(c.filter); !slices.Equal(got, c.want) {
				t.Errorf("%s: workers = %v, want %v", name, got, c.want)
			}
		}
	})

	t.Run("run stage tasks", func(t *testing.T) {
		clean()
		runID := newRun(t)
		inputs := []json.RawMessage{json.RawMessage(`[1,2]`), json.RawMessage(`[3,4]`), json.RawMessage(`[5]`)}
		for range 2 {
			if err := st.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: 1, Name: "itest-stage", Inputs: inline(inputs)}); err != nil {
				t.Fatal(err)
			}
		}

		progress, err := st.StageProgress(ctx, runID, 1)
		if err != nil || progress.QueuedAt.IsZero() {
			t.Fatalf("StageProgress = %+v, %v; want the time the stage was queued", progress, err)
		}
		progress.QueuedAt = time.Time{}
		if progress != (StageProgress{Total: 3}) {
			t.Fatalf("StageProgress = %+v; want 3 tasks after enqueueing twice", progress)
		}
		if other, err := st.StageProgress(ctx, runID, 0); err != nil || other != (StageProgress{}) {
			t.Fatalf("StageProgress of another stage = %+v, %v", other, err)
		}

		// Batch order: the claimed inputs come back oldest first, i.e. in batch order.
		w := register(t, []string{"itest-stage"}, 3, LifecycleLongRunning)
		claimed := claim(t, w)
		if len(claimed) != 3 || string(claimed[0].Input) != `[1, 2]` || string(claimed[2].Input) != `[5]` {
			t.Fatalf("claimed = %+v", claimed)
		}
		if err := st.Complete(ctx, w, claimed[1].ID, Result{State: StateSucceeded, Output: json.RawMessage(`["x"]`)}); err != nil {
			t.Fatal(err)
		}
		if err := st.Complete(ctx, w, claimed[2].ID, Result{State: StateFailed, ErrorMessage: "late"}); err != nil {
			t.Fatal(err)
		}
		if err := st.Complete(ctx, w, claimed[0].ID, Result{State: StateFailed, ErrorMessage: "first"}); err != nil {
			t.Fatal(err)
		}
		progress, err = st.StageProgress(ctx, runID, 1)
		progress.QueuedAt = time.Time{}
		if err != nil || progress != (StageProgress{Total: 3, Succeeded: 1, Failed: 2, FirstError: "first"}) {
			t.Fatalf("StageProgress after results = %+v, %v", progress, err)
		}
		outputs, err := st.StageOutputs(ctx, runID, 1)
		if err != nil || len(outputs) != 1 || string(outputs[0].Inline) != `["x"]` || outputs[0].Ref != "" {
			t.Fatalf("StageOutputs = %+v, %v", outputs, err)
		}
	})

	t.Run("run notification when the last open task of a stage finishes", func(t *testing.T) {
		clean()
		runID := newRun(t)
		listener, err := pgx.Connect(ctx, url)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = listener.Close(context.Background()) }()
		if _, err := listener.Exec(ctx, "LISTEN "+RunNotifyChannel); err != nil {
			t.Fatal(err)
		}
		inputs := []json.RawMessage{json.RawMessage(`1`), json.RawMessage(`2`)}
		if err := st.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: 0, Name: "itest-stage", Inputs: inline(inputs)}); err != nil {
			t.Fatal(err)
		}
		w := register(t, []string{"itest-stage"}, 2, LifecycleLongRunning)
		claimed := claim(t, w)
		if len(claimed) != 2 {
			t.Fatalf("claimed = %+v", claimed)
		}

		if err := st.Complete(ctx, w, claimed[0].ID, succeed); err != nil {
			t.Fatal(err)
		}
		waitCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		defer cancel()
		if n, err := listener.WaitForNotification(waitCtx); err == nil {
			t.Fatalf("non-final success notified: %+v", n)
		}

		if err := st.Complete(ctx, w, claimed[1].ID, succeed); err != nil {
			t.Fatal(err)
		}
		waitCtx, cancel = context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		n, err := listener.WaitForNotification(waitCtx)
		if err != nil || n.Payload != runID {
			t.Fatalf("notification = %+v, %v; want payload %s", n, err, runID)
		}
	})

	t.Run("failed tasks retry with backoff", func(t *testing.T) {
		clean()
		clock := &fakeClock{t: time.Now().Truncate(time.Millisecond)}
		cs := NewStore(db, clock.Now, 3, Observer{}, noEvents{})
		runID := newRun(t)
		policy := Policy{MaxAttempts: 3, BackoffType: "Exponential", BackoffInitial: 30 * time.Second}
		err := cs.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: 0, Name: "itest-retry", Policy: policy, Inputs: inline([]json.RawMessage{json.RawMessage(`1`)})})
		if err != nil {
			t.Fatal(err)
		}
		w := register(t, []string{"itest-retry"}, 1, LifecycleLongRunning)
		claimAt := func(want int, wantRetryIn time.Duration) {
			t.Helper()
			tasks, retryIn, err := cs.Claim(ctx, w)
			if err != nil {
				t.Fatal(err)
			}
			switch {
			case want == 0 && len(tasks) != 0:
				t.Fatalf("claimed %+v at %v, want nothing", tasks, clock.t)
			case want > 0 && (len(tasks) != 1 || tasks[0].Attempt != want):
				t.Fatalf("claim = %+v, want attempt %d", tasks, want)
			}
			if retryIn != wantRetryIn {
				t.Fatalf("retryIn = %v, want %v", retryIn, wantRetryIn)
			}
		}
		fail := func(id string) {
			t.Helper()
			if err := cs.Complete(ctx, w, id, Result{State: StateFailed, ErrorMessage: "boom"}); err != nil {
				t.Fatal(err)
			}
		}
		taskID := func() string {
			t.Helper()
			var id string
			if err := db.QueryRowContext(ctx, `SELECT id FROM tasks WHERE run_id = $1`, runID).Scan(&id); err != nil {
				t.Fatal(err)
			}
			return id
		}

		claimAt(1, 0)
		id := taskID()
		fail(id)
		if got := state(t, id); got.State != StateQueued || got.WorkerID != "" || got.ErrorMessage != "boom" || got.FinishedAt != nil {
			t.Fatalf("after first failure = %+v", got)
		}
		clock.Advance(29 * time.Second)
		claimAt(0, time.Second)
		clock.Advance(time.Second)
		claimAt(2, 0)
		fail(id)
		clock.Advance(59 * time.Second)
		claimAt(0, time.Second)
		clock.Advance(time.Second)
		claimAt(3, 0)
		fail(id)
		if got := state(t, id); got.State != StateFailed || got.Attempt != 3 || got.ErrorMessage != "boom" || got.FinishedAt == nil {
			t.Fatalf("after last failure = %+v", got)
		}
	})

	t.Run("failed task without policy fails at once", func(t *testing.T) {
		clean()
		w := register(t, []string{"itest-a"}, 1, LifecycleLongRunning)
		task := enqueue(t, "itest-a")
		claim(t, w)
		if err := st.Complete(ctx, w, task.ID, Result{State: StateFailed, ErrorMessage: "boom"}); err != nil {
			t.Fatal(err)
		}
		if got := state(t, task.ID); got.State != StateFailed {
			t.Fatalf("state = %s, want failed", got.State)
		}
	})

	t.Run("task with a future not-before is not claimed", func(t *testing.T) {
		clean()
		w := register(t, []string{"itest-a"}, 1, LifecycleLongRunning)
		task := enqueue(t, "itest-a")
		exec(t, `UPDATE tasks SET not_before = now() + interval '1 hour' WHERE id = $1`, task.ID)
		tasks, retryIn, err := st.Claim(ctx, w)
		if err != nil || len(tasks) != 0 {
			t.Fatalf("Claim = %+v, %v", tasks, err)
		}
		if retryIn < 59*time.Minute || retryIn > time.Hour {
			t.Fatalf("retryIn = %v, want about an hour", retryIn)
		}
	})

	t.Run("lost delivery of a stage with more attempts is redelivered", func(t *testing.T) {
		clean()
		runID := newRun(t)
		err := st.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: 0, Name: "itest-lost", Policy: Policy{MaxAttempts: 5}, Inputs: inline([]json.RawMessage{json.RawMessage(`1`)})})
		if err != nil {
			t.Fatal(err)
		}
		w := register(t, []string{"itest-lost"}, 1, LifecycleLongRunning)
		claim(t, w)
		exec(t, `UPDATE tasks SET attempt = 4 WHERE run_id = $1`, runID)
		if err := st.Deregister(ctx, w); err != nil {
			t.Fatal(err)
		}
		var state string
		if err := db.QueryRowContext(ctx, `SELECT state FROM tasks WHERE run_id = $1`, runID).Scan(&state); err != nil || state != StateQueued {
			t.Fatalf("state = %s, %v; want queued: attempt 4 < max(5, 3)", state, err)
		}
	})

	t.Run("retry without counting the attempt", func(t *testing.T) {
		clean()
		clock := &fakeClock{t: time.Now().Truncate(time.Millisecond)}
		cs := NewStore(db, clock.Now, 3, Observer{}, noEvents{})
		runID := newRun(t)
		err := cs.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: 0, Name: "itest-retry", Policy: Policy{MaxAttempts: 3}, Inputs: inline([]json.RawMessage{json.RawMessage(`1`)})})
		if err != nil {
			t.Fatal(err)
		}
		w := register(t, []string{"itest-retry"}, 1, LifecycleLongRunning)
		tasks, _, err := cs.Claim(ctx, w)
		if err != nil || len(tasks) != 1 || tasks[0].Attempt != 1 {
			t.Fatalf("first claim = %+v, %v", tasks, err)
		}
		after := 30 * time.Second
		err = cs.Complete(ctx, w, tasks[0].ID, Result{State: ResultRetry, ErrorMessage: "rate limited", RetryAfter: &after, Uncounted: true})
		if err != nil {
			t.Fatal(err)
		}
		clock.Advance(29 * time.Second)
		if again, retryIn, err := cs.Claim(ctx, w); err != nil || len(again) != 0 || retryIn != time.Second {
			t.Fatalf("claim at +29s = %+v, %v, %v", again, retryIn, err)
		}
		clock.Advance(time.Second)
		again, _, err := cs.Claim(ctx, w)
		if err != nil || len(again) != 1 || again[0].Attempt != 1 {
			t.Fatalf("claim at +30s = %+v, %v; want the same attempt 1", again, err)
		}
	})

	t.Run("non-retryable failure ends the task under a retry policy", func(t *testing.T) {
		clean()
		runID := newRun(t)
		err := st.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: 0, Name: "itest-retry", Policy: Policy{MaxAttempts: 3}, Inputs: inline([]json.RawMessage{json.RawMessage(`1`)})})
		if err != nil {
			t.Fatal(err)
		}
		w := register(t, []string{"itest-retry"}, 1, LifecycleLongRunning)
		tasks := claim(t, w)
		err = st.Complete(ctx, w, tasks[0].ID, Result{State: StateFailed, ErrorMessage: "bad input", NonRetryable: true})
		if err != nil {
			t.Fatal(err)
		}
		if got := state(t, tasks[0].ID); got.State != StateFailed || got.Attempt != 1 || got.ErrorMessage != "bad input" {
			t.Fatalf("task = %+v", got)
		}
	})

	t.Run("cancelling run tasks", func(t *testing.T) {
		clean()
		cancelled, running := newRun(t), newRun(t)
		for _, runID := range []string{cancelled, running} {
			inputs := []json.RawMessage{json.RawMessage(`1`), json.RawMessage(`2`), json.RawMessage(`3`)}
			if err := st.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: 0, Name: "itest-cancel", Inputs: inline(inputs)}); err != nil {
				t.Fatal(err)
			}
		}
		w := register(t, []string{"itest-cancel"}, 1, LifecycleLongRunning)
		var assignedID string
		if err := db.QueryRowContext(ctx, `SELECT id FROM tasks WHERE run_id = $1 AND batch_index = 0`, cancelled).Scan(&assignedID); err != nil {
			t.Fatal(err)
		}
		exec(t, `UPDATE tasks SET state = 'assigned', worker_id = $2, attempt = 1 WHERE id = $1`, assignedID, w)
		count := func(runID, taskState string) int {
			t.Helper()
			var n int
			if err := db.QueryRowContext(ctx, `SELECT count(*) FROM tasks WHERE run_id = $1 AND state = $2`, runID, taskState).Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n
		}

		// A running run's tasks are left alone by the repair path.
		if n, err := st.CancelFinishedRunTasks(ctx); err != nil || n != 0 {
			t.Fatalf("CancelFinishedRunTasks with running runs = %d, %v", n, err)
		}
		if err := st.CancelRunTasks(ctx, cancelled); err != nil {
			t.Fatal(err)
		}
		if got := count(cancelled, StateCancelled); got != 3 {
			t.Fatalf("cancelled tasks = %d, want 3", got)
		}
		if got := count(running, StateQueued); got != 3 {
			t.Fatalf("other run's queued tasks = %d, want 3", got)
		}
		stop, err := st.Heartbeat(ctx, w, []string{assignedID}, time.Hour)
		if err != nil || len(stop) != 1 || stop[0] != assignedID {
			t.Fatalf("Heartbeat = %v, %v; want the cancelled task to stop", stop, err)
		}
		if err := st.Complete(ctx, w, assignedID, succeed); !errors.Is(err, ErrTaskNotAssigned) {
			t.Fatalf("Complete of cancelled task = %v", err)
		}

		// Repair: a run that failed without its tasks being cancelled.
		exec(t, `UPDATE runs SET state = 'failed' WHERE id = $1`, running)
		if n, err := st.CancelFinishedRunTasks(ctx); err != nil || n != 3 {
			t.Fatalf("CancelFinishedRunTasks = %d, %v; want 3", n, err)
		}
		progress, err := st.StageProgress(ctx, running, 0)
		if err != nil || progress.Cancelled != 3 {
			t.Fatalf("StageProgress = %+v, %v", progress, err)
		}
	})

	t.Run("task timeout", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			maxAttempts  int
			wantState    string
			wantFinished bool
		}{
			{"no attempts left fails the task", 1, StateFailed, true},
			{"attempts left re-queue the task", 2, StateQueued, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				clean()
				clock := &fakeClock{t: time.Now().Truncate(time.Millisecond)}
				cs := NewStore(db, clock.Now, 3, Observer{}, noEvents{})
				runID := newRun(t)
				policy := Policy{MaxAttempts: tc.maxAttempts, Timeout: 2 * time.Minute}
				err := cs.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: 0, Name: "itest-timeout", Policy: policy, Inputs: inline([]json.RawMessage{json.RawMessage(`1`)})})
				if err != nil {
					t.Fatal(err)
				}
				w := register(t, []string{"itest-timeout"}, 1, LifecycleLongRunning)
				claimed, _, err := cs.Claim(ctx, w)
				if err != nil || len(claimed) != 1 {
					t.Fatalf("Claim = %+v, %v", claimed, err)
				}
				id := claimed[0].ID
				if d := claimed[0].Deadline; d == nil || !d.Equal(clock.Now().Add(2*time.Minute)) {
					t.Fatalf("deadline = %v, want %v", d, clock.Now().Add(2*time.Minute))
				}

				clock.Advance(2*time.Minute - time.Second)
				if n, err := cs.TimeOutTasks(ctx); err != nil || n != 0 {
					t.Fatalf("TimeOutTasks before the deadline = %d, %v", n, err)
				}
				clock.Advance(time.Second)
				if n, err := cs.TimeOutTasks(ctx); err != nil || n != 1 {
					t.Fatalf("TimeOutTasks at the deadline = %d, %v", n, err)
				}
				got := state(t, id)
				if got.State != tc.wantState || got.ErrorMessage != "timeout" || (got.FinishedAt != nil) != tc.wantFinished || got.Deadline != nil {
					t.Fatalf("task = %+v, want %s with message timeout and no deadline", got, tc.wantState)
				}
				stop, err := cs.Heartbeat(ctx, w, []string{id}, time.Hour)
				if err != nil || len(stop) != 1 || stop[0] != id {
					t.Fatalf("Heartbeat = %v, %v; want the timed-out task in the stop list", stop, err)
				}
				if err := cs.Complete(ctx, w, id, succeed); !errors.Is(err, ErrTaskNotAssigned) {
					t.Fatalf("late Complete = %v, want ErrTaskNotAssigned", err)
				}
			})
		}
	})

	t.Run("stage demand counts queued and assigned tasks of a stage", func(t *testing.T) {
		clean()
		runID := newRun(t)
		inputs := []json.RawMessage{json.RawMessage(`1`), json.RawMessage(`2`), json.RawMessage(`3`)}
		err := st.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: 0, Name: "itest-demand", Namespace: "itest-ns", Pipeline: "itest-pl", Policy: Policy{MaxAttempts: 1}, Inputs: inline(inputs)})
		if err != nil {
			t.Fatal(err)
		}
		enqueue(t, "itest-demand") // a bare task is no stage's demand
		w := register(t, []string{"itest-demand"}, 1, LifecycleLongRunning)
		if got := claim(t, w); len(got) != 1 {
			t.Fatalf("claimed %d tasks, want 1", len(got))
		}
		demand, err := st.StageDemand(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var got []StageDemand
		for _, d := range demand {
			if d.Name == "itest-demand" {
				got = append(got, d)
			}
		}
		want := []StageDemand{{Namespace: "itest-ns", Pipeline: "itest-pl", Name: "itest-demand", Queued: 2, Assigned: 1}}
		if !slices.Equal(got, want) {
			t.Fatalf("StageDemand = %+v, want %+v", got, want)
		}
	})

	t.Run("active tasks by worker counts assigned tasks per registered name", func(t *testing.T) {
		clean()
		named := func(name string, capacity int) string {
			id, err := st.Register(ctx, Registration{Name: name, TaskNames: []string{"itest-active"}, Capacity: capacity, Lifecycle: LifecycleLongRunning, ProtocolVersion: Protocol11})
			if err != nil {
				t.Fatal(err)
			}
			return id
		}
		busy := named("itest-active-busy", 2)
		named("itest-active-idle", 2)
		for range 2 {
			enqueue(t, "itest-active")
		}
		if got := claim(t, busy); len(got) != 2 {
			t.Fatalf("claimed %d tasks, want 2", len(got))
		}
		got, err := st.ActiveTasksByWorker(ctx, []string{"itest-active-busy", "itest-active-idle", "itest-active-unknown"})
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]int{"itest-active-busy": 2, "itest-active-idle": 0}
		if len(got) != len(want) || got["itest-active-busy"] != 2 || got["itest-active-idle"] != 0 {
			t.Fatalf("ActiveTasksByWorker = %v, want %v (an unknown name is absent)", got, want)
		}
	})

	// Queue scope: itest-ns-a and itest-ns-b each run pipeline itest-scope with the stage itest-scope-fetch.
	const scopedStage = "itest-scope-fetch"
	scopeA := &Scope{Namespace: "itest-ns-a", Pipeline: "itest-scope"}
	scopeB := &Scope{Namespace: "itest-ns-b", Pipeline: "itest-scope"}
	// queueStage queues n tasks of the stage in the scope; stageIndex keeps the tasks of one run apart.
	queueStage := func(t *testing.T, runID string, stageIndex int, scope *Scope, n int, policy Policy) {
		t.Helper()
		inputs := make([]json.RawMessage, n)
		for i := range inputs {
			inputs[i] = json.RawMessage(`1`)
		}
		policy.MaxAttempts = 1
		err := st.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: stageIndex, Name: scopedStage, Namespace: scope.Namespace, Pipeline: scope.Pipeline, Policy: policy, Inputs: inline(inputs)})
		if err != nil {
			t.Fatal(err)
		}
	}
	registerScoped := func(t *testing.T, scope *Scope, capacity int) string {
		t.Helper()
		id, err := st.Register(ctx, Registration{Name: "itest-worker", TaskNames: []string{scopedStage}, Capacity: capacity, Lifecycle: LifecycleLongRunning, Scope: scope, ProtocolVersion: Protocol11})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	namespacesOf := func(tasks []Task) []string {
		var out []string
		for _, task := range tasks {
			out = append(out, task.Namespace)
		}
		slices.Sort(out)
		return out
	}

	t.Run("a scoped worker claims only the tasks of its pipeline", func(t *testing.T) {
		clean()
		runID := newRun(t)
		queueStage(t, runID, 0, scopeA, 2, Policy{})
		queueStage(t, runID, 1, scopeB, 2, Policy{})
		a, b := registerScoped(t, scopeA, 4), registerScoped(t, scopeB, 4)
		if got := namespacesOf(claim(t, a)); !slices.Equal(got, []string{"itest-ns-a", "itest-ns-a"}) {
			t.Fatalf("worker A claimed tasks of %v, want two of itest-ns-a", got)
		}
		if got := namespacesOf(claim(t, b)); !slices.Equal(got, []string{"itest-ns-b", "itest-ns-b"}) {
			t.Fatalf("worker B claimed tasks of %v, want two of itest-ns-b", got)
		}
		workers, err := st.ListWorkers(ctx, WorkerFilter{TaskName: scopedStage})
		if err != nil || len(workers) != 2 || workers[0].Scope == nil || *workers[0].Scope != *scopeA || *workers[1].Scope != *scopeB {
			t.Fatalf("ListWorkers = %+v, %v; want the two scopes", workers, err)
		}
	})

	t.Run("an unscoped worker claims every scope and bare tasks", func(t *testing.T) {
		clean()
		runID := newRun(t)
		queueStage(t, runID, 0, scopeA, 1, Policy{})
		queueStage(t, runID, 1, scopeB, 1, Policy{})
		enqueue(t, scopedStage)
		w := register(t, []string{scopedStage}, 5, LifecycleLongRunning)
		if got := namespacesOf(claim(t, w)); !slices.Equal(got, []string{"", "itest-ns-a", "itest-ns-b"}) {
			t.Fatalf("claimed tasks of %v, want both scopes and the bare task", got)
		}
	})

	t.Run("a scoped worker never claims bare tasks", func(t *testing.T) {
		clean()
		enqueue(t, scopedStage)
		a := registerScoped(t, scopeA, 2)
		if got := claim(t, a); len(got) != 0 {
			t.Fatalf("scoped worker claimed %+v, want nothing", got)
		}
	})

	t.Run("maxParallel is per queue", func(t *testing.T) {
		clean()
		runID := newRun(t)
		queueStage(t, runID, 0, scopeA, 2, Policy{MaxParallel: 1})
		queueStage(t, runID, 1, scopeB, 2, Policy{MaxParallel: 1})
		w := register(t, []string{scopedStage}, 2, LifecycleLongRunning)
		got := claim(t, w)
		if want := []string{"itest-ns-a", "itest-ns-b"}; !slices.Equal(namespacesOf(got), want) {
			t.Fatalf("claimed tasks of %v, want one of each scope: %v", namespacesOf(got), got)
		}
		// Both queues are at their limit now.
		if more := claim(t, register(t, []string{scopedStage}, 2, LifecycleLongRunning)); len(more) != 0 {
			t.Fatalf("a second worker claimed %+v past the limits", more)
		}
	})

	t.Run("TestScopedWorkerNeverClaimsAnotherNamespace", func(t *testing.T) {
		clean()
		runID := newRun(t)
		queueStage(t, runID, 0, scopeB, 1, Policy{}) // same pipeline name and stage name, other namespace
		queueStage(t, runID, 1, scopeA, 1, Policy{})
		enqueue(t, scopedStage) // a bare task of the same name
		w := registerScoped(t, scopeA, 4)
		got := claim(t, w)
		if len(got) != 1 || got[0].Namespace != scopeA.Namespace || got[0].Pipeline != scopeA.Pipeline {
			t.Fatalf("worker scoped to %+v claimed %+v, want only the task of itest-ns-a", scopeA, got)
		}
		if again := claim(t, w); len(again) != 0 {
			t.Fatalf("second claim = %+v, want none: the other tasks belong to another namespace or to no namespace", again)
		}
	})

	t.Run("ListWorkers and QueueStats narrow to a namespace", func(t *testing.T) {
		clean()
		runID := newRun(t)
		queueStage(t, runID, 0, scopeA, 1, Policy{})
		queueStage(t, runID, 1, scopeB, 1, Policy{})
		enqueue(t, scopedStage)
		registerScoped(t, scopeA, 2)
		registerScoped(t, scopeB, 3)
		register(t, []string{scopedStage}, 5, LifecycleLongRunning) // unscoped

		workers, err := st.ListWorkers(ctx, WorkerFilter{TaskName: scopedStage, Namespace: scopeA.Namespace})
		if err != nil || len(workers) != 1 || workers[0].Scope == nil || *workers[0].Scope != *scopeA {
			t.Fatalf("ListWorkers(itest-ns-a) = %+v, %v; want the worker scoped to it only", workers, err)
		}
		if workers, err := st.ListWorkers(ctx, WorkerFilter{TaskName: scopedStage, Namespace: "itest-ns-none"}); err != nil || len(workers) != 0 {
			t.Fatalf("ListWorkers(itest-ns-none) = %+v, %v; want none", workers, err)
		}
		if workers, err := st.ListWorkers(ctx, WorkerFilter{TaskName: scopedStage}); err != nil || len(workers) != 3 {
			t.Fatalf("ListWorkers without a namespace = %d workers, %v; want all 3", len(workers), err)
		}

		statOf := func(namespace string) QueueStat {
			stats, err := st.QueueStats(ctx, namespace)
			if err != nil {
				t.Fatal(err)
			}
			for _, stat := range stats {
				if stat.TaskName == scopedStage {
					return stat
				}
			}
			return QueueStat{}
		}
		if stat := statOf("itest-ns-a"); stat.Queued != 1 || stat.Workers != 1 || stat.Capacity != 2 {
			t.Errorf("QueueStats(itest-ns-a) = %+v, want 1 queued task and the one worker scoped to it", stat)
		}
		if stat := statOf(""); stat.Queued != 3 || stat.Workers != 3 || stat.Capacity != 10 {
			t.Errorf("QueueStats() = %+v, want everything: 3 queued tasks (a bare one too) and 3 workers", stat)
		}
		if stat := statOf("itest-ns-none"); stat.Queued != 0 || stat.Workers != 0 {
			t.Errorf("QueueStats(itest-ns-none) = %+v, want nothing", stat)
		}
	})

	t.Run("a pause stops the queue of one scope only", func(t *testing.T) {
		clean()
		runID := newRun(t)
		queueStage(t, runID, 0, scopeA, 2, Policy{})
		queueStage(t, runID, 1, scopeB, 2, Policy{})
		exec(t, `INSERT INTO stage_queues (namespace, pipeline, name, paused_until) VALUES ($1, $2, $3, now() + interval '1 hour')`,
			scopeA.Namespace, scopeA.Pipeline, scopedStage)

		pauses, err := st.ActivePauses(ctx)
		var ours []QueuePause
		for _, p := range pauses {
			if p.Name == scopedStage {
				ours = append(ours, p)
			}
		}
		if err != nil || len(ours) != 1 || ours[0].Namespace != scopeA.Namespace || ours[0].Pipeline != scopeA.Pipeline {
			t.Fatalf("ActivePauses = %+v, %v; want only the queue of itest-ns-a", pauses, err)
		}
		if got := claim(t, registerScoped(t, scopeA, 4)); len(got) != 0 {
			t.Fatalf("worker A claimed %+v from its paused queue", got)
		}
		if got := namespacesOf(claim(t, registerScoped(t, scopeB, 4))); !slices.Equal(got, []string{"itest-ns-b", "itest-ns-b"}) {
			t.Fatalf("worker B claimed tasks of %v, want both of itest-ns-b", got)
		}
		w := register(t, []string{scopedStage}, 4, LifecycleLongRunning)
		_, retryIn, err := st.Claim(ctx, w)
		if err != nil || retryIn < 59*time.Minute {
			t.Fatalf("retryIn = %v, %v; want the end of the pause of itest-ns-a", retryIn, err)
		}
	})

	t.Run("a suspended pipeline's queued tasks are held until it resumes", func(t *testing.T) {
		clean()
		runID := newRun(t) // creates the pipeline itest-stage/p
		held := &Scope{Namespace: "itest-stage", Pipeline: "p"}
		queueStage(t, runID, 0, held, 2, Policy{})
		w := register(t, []string{scopedStage}, 2, LifecycleLongRunning)
		setSuspend := func(suspended bool) {
			exec(t, `UPDATE pipelines SET spec = jsonb_set(spec, '{suspend}', to_jsonb($3::boolean)) WHERE namespace = $1 AND name = $2`,
				held.Namespace, held.Pipeline, suspended)
		}
		queueStat := func() QueueStat {
			stats, err := st.QueueStats(ctx, "")
			if err != nil {
				t.Fatal(err)
			}
			for _, stat := range stats {
				if stat.TaskName == scopedStage {
					return stat
				}
			}
			t.Fatalf("QueueStats has no %s: %+v", scopedStage, stats)
			return QueueStat{}
		}

		setSuspend(true)
		if got := claim(t, w); len(got) != 0 {
			t.Fatalf("claimed %+v from a suspended pipeline", got)
		}
		time.Sleep(50 * time.Millisecond)
		if stat := queueStat(); stat.Queued != 2 || stat.OldestQueuedAge != 0 {
			t.Fatalf("queue stat = %+v, want 2 queued and no claimable task", stat)
		}
		var queued int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM tasks WHERE name = $1 AND state = 'queued'`, scopedStage).Scan(&queued); err != nil || queued != 2 {
			t.Fatalf("queued tasks = %d, %v; want both held", queued, err)
		}

		setSuspend(false)
		got := claim(t, w)
		if len(got) != 2 {
			t.Fatalf("claimed %d tasks after resuming, want 2", len(got))
		}
		if stat := queueStat(); stat.Queued != 0 || stat.Assigned != 2 {
			t.Fatalf("queue stat after the claim = %+v, want 2 assigned", stat)
		}
		if err := st.Complete(ctx, w, got[0].ID, succeed); err != nil {
			t.Fatalf("Complete after resuming: %v", err)
		}
	})

	t.Run("assigned tasks of a suspended pipeline can finish", func(t *testing.T) {
		clean()
		runID := newRun(t)
		held := &Scope{Namespace: "itest-stage", Pipeline: "p"}
		queueStage(t, runID, 0, held, 2, Policy{})
		w := register(t, []string{scopedStage}, 1, LifecycleLongRunning)
		got := claim(t, w)
		if len(got) != 1 {
			t.Fatalf("claimed %d tasks, want 1", len(got))
		}
		exec(t, `UPDATE pipelines SET spec = jsonb_set(spec, '{suspend}', 'true') WHERE namespace = 'itest-stage' AND name = 'p'`)
		if err := st.Complete(ctx, w, got[0].ID, succeed); err != nil {
			t.Fatalf("Complete while suspended: %v", err)
		}
		if again := claim(t, w); len(again) != 0 {
			t.Fatalf("claimed %+v of the held task", again)
		}
	})

	t.Run("scoped workers of other pipelines are not available workers", func(t *testing.T) {
		clean()
		registerScoped(t, scopeA, 1)
		n, err := st.CountAvailableWorkers(ctx, scopeA.Namespace, scopeA.Pipeline, scopedStage)
		if err != nil || n != 1 {
			t.Fatalf("CountAvailableWorkers for A = %d, %v; want 1", n, err)
		}
		n, err = st.CountAvailableWorkers(ctx, scopeB.Namespace, scopeB.Pipeline, scopedStage)
		if err != nil || n != 0 {
			t.Fatalf("CountAvailableWorkers for B = %d, %v; want 0", n, err)
		}
		register(t, []string{scopedStage}, 1, LifecycleLongRunning)
		if n, err = st.CountAvailableWorkers(ctx, scopeB.Namespace, scopeB.Pipeline, scopedStage); err != nil || n != 1 {
			t.Fatalf("CountAvailableWorkers for B with an unscoped worker = %d, %v; want 1", n, err)
		}
	})

	t.Run("claimed tasks carry their metadata", func(t *testing.T) {
		clean()
		runID := newRun(t)
		inputs := []json.RawMessage{json.RawMessage(`1`), json.RawMessage(`2`)}
		policy := Policy{MaxAttempts: 4, Timeout: time.Minute}
		err := st.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: 2, Name: "itest-meta", Namespace: "itest-ns", Pipeline: "itest-pl", Policy: policy, Inputs: inline(inputs)})
		if err != nil {
			t.Fatal(err)
		}
		err = st.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: 3, Name: "itest-meta-plain", Namespace: "itest-ns", Pipeline: "itest-pl", Policy: Policy{MaxAttempts: 1}, Inputs: inline(inputs[:1])})
		if err != nil {
			t.Fatal(err)
		}
		w := register(t, []string{"itest-meta", "itest-meta-plain"}, 4, LifecycleLongRunning)
		bare := enqueue(t, "itest-meta-plain")
		claimed := claim(t, w)
		if len(claimed) != 4 {
			t.Fatalf("claimed %d tasks, want 4", len(claimed))
		}
		byName := map[string][]Task{}
		for _, task := range claimed {
			byName[task.Name] = append(byName[task.Name], task)
		}
		if len(byName["itest-meta"]) != 2 {
			t.Fatalf("claimed = %+v", claimed)
		}
		for i, task := range byName["itest-meta"] {
			if task.RunID != runID || task.Namespace != "itest-ns" || task.Pipeline != "itest-pl" || task.MaxAttempts != 4 ||
				task.StageIndex == nil || *task.StageIndex != 2 || task.BatchIndex == nil || *task.BatchIndex != i ||
				task.BatchCount == nil || *task.BatchCount != 2 || task.Deadline == nil {
				t.Fatalf("stage task %d = %+v", i, task)
			}
		}
		for _, task := range byName["itest-meta-plain"] {
			if task.ID == bare.ID {
				if task.RunID != "" || task.StageIndex != nil || task.BatchCount != nil || task.MaxAttempts != 1 || task.Deadline != nil {
					t.Fatalf("bare task = %+v, want only maxAttempts 1", task)
				}
				continue
			}
			if task.Deadline != nil || task.MaxAttempts != 1 || task.BatchCount == nil || *task.BatchCount != 1 {
				t.Fatalf("stage task without timeout = %+v, want no deadline", task)
			}
		}
		if got := state(t, bare.ID); got.MaxAttempts != 1 || got.RunID != "" {
			t.Fatalf("GetTask of bare task = %+v", got)
		}
	})

	t.Run("maxParallel bounds assigned tasks across concurrent claims", func(t *testing.T) {
		const limit, total, workerCount = 4, 20, 10
		for round := range 5 {
			clean()
			runID := newRun(t)
			inputs := make([]json.RawMessage, total)
			for i := range inputs {
				inputs[i] = json.RawMessage(`1`)
			}
			err := st.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: 0, Name: "itest-limited", Policy: Policy{MaxAttempts: 1, MaxParallel: limit}, Inputs: inline(inputs)})
			if err != nil {
				t.Fatal(err)
			}
			ids := make([]string, workerCount)
			for i := range ids {
				ids[i] = register(t, []string{"itest-limited"}, total, LifecycleLongRunning)
			}
			assigned := func() int {
				t.Helper()
				var n int
				if err := db.QueryRowContext(ctx, `SELECT count(*) FROM tasks WHERE run_id = $1 AND state = 'assigned'`, runID).Scan(&n); err != nil {
					t.Fatal(err)
				}
				return n
			}

			var mu sync.Mutex
			var got []Task
			owner := map[string]string{}
			var wg sync.WaitGroup
			for _, w := range ids {
				wg.Go(func() {
					tasks, _, err := st.Claim(ctx, w)
					if err != nil {
						t.Error(err)
						return
					}
					mu.Lock()
					defer mu.Unlock()
					for _, task := range tasks {
						got = append(got, task)
						owner[task.ID] = w
					}
				})
			}
			wg.Wait()
			if len(got) > limit || assigned() > limit {
				t.Fatalf("round %d: %d tasks claimed, %d assigned, limit %d", round, len(got), assigned(), limit)
			}
			if len(got) != limit {
				t.Fatalf("round %d: %d tasks claimed, want exactly %d (20 are queued)", round, len(got), limit)
			}

			// Completing one frees exactly one slot.
			if err := st.Complete(ctx, owner[got[0].ID], got[0].ID, succeed); err != nil {
				t.Fatal(err)
			}
			more := claim(t, ids[0])
			if len(more) != 1 || assigned() != limit {
				t.Fatalf("round %d: after one completion claimed %d, assigned %d; want 1 and %d", round, len(more), assigned(), limit)
			}
			if again := claim(t, ids[1]); len(again) != 0 {
				t.Fatalf("round %d: claimed %d beyond the limit", round, len(again))
			}
		}
	})

	t.Run("limit counts assigned tasks across runs of the same stage", func(t *testing.T) {
		clean()
		first, second := newRun(t), newRun(t)
		policy := Policy{MaxAttempts: 1, MaxParallel: 2}
		for _, runID := range []string{first, second} {
			inputs := []json.RawMessage{json.RawMessage(`1`), json.RawMessage(`2`)}
			if err := st.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: 0, Name: "itest-limited", Policy: policy, Inputs: inline(inputs)}); err != nil {
				t.Fatal(err)
			}
		}
		w := register(t, []string{"itest-limited"}, 10, LifecycleLongRunning)
		got := claim(t, w)
		if len(got) != 2 {
			t.Fatalf("claimed %d tasks, want 2 (limit across both runs)", len(got))
		}
	})

	t.Run("unlimited stages ignore other stages' limits", func(t *testing.T) {
		clean()
		runID := newRun(t)
		inputs := []json.RawMessage{json.RawMessage(`1`), json.RawMessage(`2`), json.RawMessage(`3`)}
		if err := st.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: 0, Name: "itest-limited", Policy: Policy{MaxAttempts: 1, MaxParallel: 1}, Inputs: inline(inputs)}); err != nil {
			t.Fatal(err)
		}
		if err := st.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: 1, Name: "itest-free", Policy: Policy{MaxAttempts: 1}, Inputs: inline(inputs)}); err != nil {
			t.Fatal(err)
		}
		w := register(t, []string{"itest-limited", "itest-free"}, 10, LifecycleLongRunning)
		got := claim(t, w)
		counts := map[string]int{}
		for _, task := range got {
			counts[task.Name]++
		}
		if counts["itest-limited"] != 1 || counts["itest-free"] != 3 {
			t.Fatalf("claimed %v, want 1 limited and 3 free", counts)
		}
	})

	t.Run("rate limit allows max claims per period", func(t *testing.T) {
		clean()
		clock := &fakeClock{t: time.Now().Truncate(time.Millisecond)}
		cs := NewStore(db, clock.Now, 3, Observer{}, noEvents{})
		runID := newRun(t)
		inputs := make([]json.RawMessage, 20)
		for i := range inputs {
			inputs[i] = json.RawMessage(`1`)
		}
		policy := Policy{MaxAttempts: 1, RateMax: 5, RatePeriod: time.Second}
		if err := cs.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: 0, Name: "itest-rate", Policy: policy, Inputs: inline(inputs)}); err != nil {
			t.Fatal(err)
		}
		ids := []string{
			register(t, []string{"itest-rate"}, 20, LifecycleLongRunning),
			register(t, []string{"itest-rate"}, 20, LifecycleLongRunning),
			register(t, []string{"itest-rate"}, 20, LifecycleLongRunning),
		}
		claimAll := func() (total int, maxRetryIn time.Duration) {
			t.Helper()
			var mu sync.Mutex
			var wg sync.WaitGroup
			for _, w := range ids {
				wg.Go(func() {
					tasks, retryIn, err := cs.Claim(ctx, w)
					if err != nil {
						t.Error(err)
						return
					}
					mu.Lock()
					defer mu.Unlock()
					total += len(tasks)
					maxRetryIn = max(maxRetryIn, retryIn)
				})
			}
			wg.Wait()
			return total, maxRetryIn
		}

		if got, _ := claimAll(); got != 5 {
			t.Fatalf("claims at t0 = %d, want 5 across three workers", got)
		}
		clock.Advance(999 * time.Millisecond)
		got, retryIn := claimAll()
		if got != 0 {
			t.Fatalf("claims at +999ms = %d, want 0", got)
		}
		if retryIn <= 0 || retryIn > minRetryIn {
			t.Fatalf("retryIn at +999ms = %v, want the 1ms to the window end rounded up to %v", retryIn, minRetryIn)
		}
		clock.Advance(time.Millisecond)
		if got, _ := claimAll(); got != 5 {
			t.Fatalf("claims at +1s = %d, want 5 more", got)
		}
		var logged int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM task_claims WHERE name = 'itest-rate'`).Scan(&logged); err != nil || logged != 10 {
			t.Fatalf("logged claims = %d, %v; want 10", logged, err)
		}
		clock.Advance(time.Hour)
		if n, err := cs.PruneClaims(ctx); err != nil || n != 10 {
			t.Fatalf("PruneClaims = %d, %v; want 10", n, err)
		}
	})

	t.Run("stage without rateLimit is claimed in one go", func(t *testing.T) {
		clean()
		runID := newRun(t)
		inputs := make([]json.RawMessage, 20)
		for i := range inputs {
			inputs[i] = json.RawMessage(`1`)
		}
		if err := st.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: 0, Name: "itest-free", Policy: Policy{MaxAttempts: 1}, Inputs: inline(inputs)}); err != nil {
			t.Fatal(err)
		}
		w := register(t, []string{"itest-free"}, 20, LifecycleLongRunning)
		if got := claim(t, w); len(got) != 20 {
			t.Fatalf("claimed %d tasks, want 20", len(got))
		}
		var logged int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM task_claims WHERE name = 'itest-free'`).Scan(&logged); err != nil || logged != 0 {
			t.Fatalf("logged claims = %d, %v; want none for an unlimited stage", logged, err)
		}
	})

	t.Run("pauseStage pauses the stage queue with doubling length", func(t *testing.T) {
		clean()
		clock := &fakeClock{t: time.Now().Truncate(time.Millisecond)}
		cs := NewStore(db, clock.Now, 3, Observer{}, noEvents{})
		// A second orchestrator replica: its own pool, the same database.
		db2, err := database.Open(ctx, url, database.Pool{MaxOpen: 5, MaxIdle: 2})
		if err != nil {
			t.Fatal(err)
		}
		defer db2.Close()
		replica := NewStore(db2, clock.Now, 3, Observer{}, noEvents{})

		runID := newRun(t)
		inputs := []json.RawMessage{json.RawMessage(`1`), json.RawMessage(`2`), json.RawMessage(`3`)}
		policy := Policy{MaxAttempts: 3, PauseInitial: 30 * time.Second, PauseMax: 5 * time.Minute}
		if err := cs.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: 0, Name: "itest-pause", Policy: policy, Inputs: inline(inputs)}); err != nil {
			t.Fatal(err)
		}
		w := register(t, []string{"itest-pause"}, 1, LifecycleLongRunning)
		claimOne := func(store *Store) (Task, bool) {
			t.Helper()
			tasks, _, err := store.Claim(ctx, w)
			if err != nil {
				t.Fatal(err)
			}
			if len(tasks) == 0 {
				return Task{}, false
			}
			return tasks[0], true
		}
		signal := func(task Task) {
			t.Helper()
			err := cs.Complete(ctx, w, task.ID, Result{State: ResultRetry, ErrorMessage: "throttled", PauseStage: true, Uncounted: true})
			if err != nil {
				t.Fatal(err)
			}
		}

		first, ok := claimOne(cs)
		if !ok || first.Attempt != 1 {
			t.Fatalf("first claim = %+v, %v", first, ok)
		}
		signal(first)
		if got := state(t, first.ID); got.State != StateQueued || got.Attempt != 0 {
			t.Fatalf("signalling task = %+v, want queued with the delivery given back", got)
		}
		pauses, err := replica.ActivePauses(ctx)
		if err != nil || len(pauses) != 1 || !pauseEnd(pauses, "itest-pause").Equal(clock.Now().Add(30*time.Second)) {
			t.Fatalf("ActivePauses = %v, %v; want itest-pause paused for 30s", pauses, err)
		}

		clock.Advance(29 * time.Second)
		if _, ok := claimOne(replica); ok {
			t.Fatal("the second replica claimed during the pause")
		}
		clock.Advance(time.Second)
		again, ok := claimOne(replica)
		if !ok || again.ID != first.ID || again.Attempt != 1 {
			t.Fatalf("claim after the pause = %+v, %v; want the same task with the same attempt 1", again, ok)
		}

		// A second signal pauses for 60s.
		signal(again)
		pauses, err = cs.ActivePauses(ctx)
		if err != nil || !pauseEnd(pauses, "itest-pause").Equal(clock.Now().Add(time.Minute)) {
			t.Fatalf("ActivePauses = %v, %v; want a 60s pause", pauses, err)
		}
		clock.Advance(time.Minute)
		third, ok := claimOne(cs)
		if !ok || third.Attempt != 1 {
			t.Fatalf("claim after the second pause = %+v, %v", third, ok)
		}

		// Success of a task claimed after the pause resets the doubling.
		if err := cs.Complete(ctx, w, third.ID, succeed); err != nil {
			t.Fatal(err)
		}
		next, ok := claimOne(cs)
		if !ok {
			t.Fatal("no claim after a success")
		}
		signal(next)
		pauses, err = cs.ActivePauses(ctx)
		if err != nil || !pauseEnd(pauses, "itest-pause").Equal(clock.Now().Add(30*time.Second)) {
			t.Fatalf("ActivePauses = %v, %v; want the pause back at 30s", pauses, err)
		}
	})

	t.Run("pauseStage without a declared pause only re-queues", func(t *testing.T) {
		clean()
		clock := &fakeClock{t: time.Now().Truncate(time.Millisecond)}
		cs := NewStore(db, clock.Now, 3, Observer{}, noEvents{})
		runID := newRun(t)
		err := cs.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: 0, Name: "itest-nopause", Policy: Policy{MaxAttempts: 1}, Inputs: inline([]json.RawMessage{json.RawMessage(`1`)})})
		if err != nil {
			t.Fatal(err)
		}
		w := register(t, []string{"itest-nopause"}, 1, LifecycleLongRunning)
		tasks, _, err := cs.Claim(ctx, w)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("Claim = %+v, %v", tasks, err)
		}
		retryAfter := 10 * time.Second
		err = cs.Complete(ctx, w, tasks[0].ID, Result{State: ResultRetry, PauseStage: true, Uncounted: true, RetryAfter: &retryAfter})
		if err != nil {
			t.Fatal(err)
		}
		if pauses, err := cs.ActivePauses(ctx); err != nil || len(pauses) != 0 {
			t.Fatalf("ActivePauses = %v, %v; want none", pauses, err)
		}
		if got, _, _ := cs.Claim(ctx, w); len(got) != 0 {
			t.Fatalf("claimed %+v before retryAfterSeconds passed", got)
		}
		clock.Advance(10 * time.Second)
		if got, _, _ := cs.Claim(ctx, w); len(got) != 1 || got[0].Attempt != 1 {
			t.Fatalf("claim after retryAfter = %+v, want the same attempt", got)
		}
	})

	t.Run("claims higher priority first, then oldest", func(t *testing.T) {
		clean()
		low, urgent := newRun(t), newRun(t)
		inputs := []json.RawMessage{json.RawMessage(`1`), json.RawMessage(`2`)}
		if err := st.EnqueueStage(ctx, StageBatch{RunID: low, StageIndex: 0, Name: "itest-prio", Policy: Policy{MaxAttempts: 1}, Inputs: inline(inputs)}); err != nil {
			t.Fatal(err)
		}
		// Queued later, claimed first.
		if err := st.EnqueueStage(ctx, StageBatch{RunID: urgent, StageIndex: 0, Name: "itest-prio", Priority: 10, Policy: Policy{MaxAttempts: 1}, Inputs: inline(inputs)}); err != nil {
			t.Fatal(err)
		}
		w := register(t, []string{"itest-prio"}, 3, LifecycleLongRunning)
		got := claim(t, w)
		if len(got) != 3 {
			t.Fatalf("claimed %d tasks, want 3", len(got))
		}
		if got[0].RunID != urgent || got[1].RunID != urgent || got[2].RunID != low || got[0].Priority != 10 || got[2].Priority != 0 {
			t.Fatalf("claim order = %+v, want the two priority-10 tasks first (in batch order), then the oldest priority-0 task", got)
		}
		if *got[0].BatchIndex != 0 || *got[1].BatchIndex != 1 || *got[2].BatchIndex != 0 {
			t.Fatalf("batch indexes = %d %d %d, want 0 1 0", *got[0].BatchIndex, *got[1].BatchIndex, *got[2].BatchIndex)
		}
	})

	t.Run("equal priority keeps the oldest-first order", func(t *testing.T) {
		clean()
		w := register(t, []string{"itest-prio"}, 3, LifecycleLongRunning)
		first, second, third := enqueue(t, "itest-prio"), enqueue(t, "itest-prio"), enqueue(t, "itest-prio")
		got := claim(t, w)
		if len(got) != 3 || got[0].ID != first.ID || got[1].ID != second.ID || got[2].ID != third.ID {
			t.Fatalf("claim order = %+v, want %s %s %s", got, first.ID, second.ID, third.ID)
		}
	})

	t.Run("candidate queries are served in order by their claim indexes", func(t *testing.T) {
		clean()
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		for _, q := range []string{`SET LOCAL enable_seqscan = off`, `SET LOCAL enable_bitmapscan = off`} {
			if _, err := tx.ExecContext(ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		var plan string
		err = tx.QueryRowContext(ctx, `EXPLAIN (FORMAT JSON) `+candidateSQL, "itest-prio", time.Now(), 10, `[]`).Scan(&plan)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(plan, "tasks_claim_idx") {
			t.Fatalf("plan does not use tasks_claim_idx: %s", plan)
		}
		// Both indexes can serve the scoped query's filter, and which one the planner prefers depends on the
		// table statistics the earlier subtests left behind. Dropping tasks_claim_idx in this transaction (rolled
		// back below) leaves the planner no choice, so that the check tests whether the scoped index can serve the
		// query in order, not how the planner prices it.
		if _, err := tx.ExecContext(ctx, `DROP INDEX tasks_claim_idx`); err != nil {
			t.Fatal(err)
		}
		err = tx.QueryRowContext(ctx, `EXPLAIN (FORMAT JSON) `+scopedCandidateSQL, "itest-prio", time.Now(), 10, "itest-ns", "itest-pl").Scan(&plan)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(plan, "tasks_scoped_claim_idx") {
			t.Fatalf("plan does not use tasks_scoped_claim_idx: %s", plan)
		}
		if strings.Contains(plan, `"Node Type": "Sort"`) {
			t.Fatalf("plan sorts the candidates: %s", plan)
		}
	})

	t.Run("prune deletes only old finished tasks without a run", func(t *testing.T) {
		clean()
		w := register(t, []string{"itest-prune"}, 3, LifecycleLongRunning)
		oldDone, oldFailed, recent := enqueue(t, "itest-prune"), enqueue(t, "itest-prune"), enqueue(t, "itest-prune")
		queued := enqueue(t, "itest-prune")
		claimed := claim(t, w)
		if len(claimed) != 3 {
			t.Fatalf("claimed %d tasks, want 3", len(claimed))
		}
		for _, id := range []string{oldDone.ID, recent.ID} {
			if err := st.Complete(ctx, w, id, succeed); err != nil {
				t.Fatal(err)
			}
		}
		if err := st.Complete(ctx, w, oldFailed.ID, Result{State: StateFailed, ErrorMessage: "boom", NonRetryable: true}); err != nil {
			t.Fatal(err)
		}
		exec(t, `UPDATE tasks SET finished_at = now() - interval '8 days' WHERE id IN ($1, $2)`, oldDone.ID, oldFailed.ID)
		runTask := newRun(t)
		if err := st.EnqueueStage(ctx, StageBatch{RunID: runTask, StageIndex: 0, Name: "itest-prune", Policy: Policy{MaxAttempts: 1}, Inputs: inline([]json.RawMessage{json.RawMessage(`1`)})}); err != nil {
			t.Fatal(err)
		}
		exec(t, `UPDATE tasks SET state = 'succeeded', finished_at = now() - interval '8 days' WHERE run_id = $1`, runTask)

		cutoff := time.Now().Add(-7 * 24 * time.Hour)
		if n, err := st.PruneTasks(ctx, cutoff, 1); err != nil || n != 1 {
			t.Fatalf("PruneTasks with limit 1 = %d, %v; want 1", n, err)
		}
		if n, err := st.PruneTasks(ctx, cutoff, 10); err != nil || n != 1 {
			t.Fatalf("second PruneTasks = %d, %v; want the other old task", n, err)
		}
		for _, id := range []string{oldDone.ID, oldFailed.ID} {
			if _, err := st.GetTask(ctx, id); !errors.Is(err, ErrTaskNotFound) {
				t.Fatalf("old task %s still exists: %v", id, err)
			}
		}
		for _, id := range []string{recent.ID, queued.ID} {
			if _, err := st.GetTask(ctx, id); err != nil {
				t.Fatalf("task %s was pruned: %v", id, err)
			}
		}
		var stageTasks int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM tasks WHERE run_id = $1`, runTask).Scan(&stageTasks); err != nil || stageTasks != 1 {
			t.Fatalf("run task count = %d, %v; PruneTasks must leave tasks of runs to the run pruner", stageTasks, err)
		}
	})

	t.Run("a result through another credential leaves the task unchanged", func(t *testing.T) {
		clean()
		register := func(principal string) string {
			t.Helper()
			id, err := st.Register(ctx, Registration{Name: "itest-worker", TaskNames: []string{"itest-a"}, Capacity: 1, Lifecycle: LifecycleLongRunning, ProtocolVersion: Protocol11, Principal: principal})
			if err != nil {
				t.Fatal(err)
			}
			return id
		}
		owner, other := register("pod:owner"), register("pod:other")
		if got, err := st.WorkerSession(ctx, owner); err != nil || got.Principal != "pod:owner" || got.Scope != nil {
			t.Fatalf("WorkerSession(owner) = %+v, %v, want the principal pod:owner and no scope", got, err)
		}
		scoped := registerScoped(t, scopeA, 1)
		if got, err := st.WorkerSession(ctx, scoped); err != nil || got.Scope == nil || *got.Scope != *scopeA {
			t.Fatalf("WorkerSession(scoped) = %+v, %v, want the scope %+v", got, err, scopeA)
		}
		if _, err := st.WorkerSession(ctx, "11111111-1111-1111-1111-111111111111"); !errors.Is(err, ErrWorkerNotFound) {
			t.Fatalf("WorkerSession(unknown) error = %v, want ErrWorkerNotFound", err)
		}
		task := enqueue(t, "itest-a")
		if claimed := claim(t, owner); len(claimed) != 1 || claimed[0].ID != task.ID {
			t.Fatalf("claimed = %+v, want the task", claimed)
		}

		mux := http.NewServeMux()
		Routes(mux, Deps{Registry: st, Queue: st, Waker: NewWaker(), Timing: testTiming(), MaxBodyBytes: 1 << 20, Log: slog.New(slog.DiscardHandler)})
		asOther := authn.WithPrincipal(ctx, authn.Principal{Namespace: "ns", ServiceAccount: "sa", PodUID: "other"})
		report := func(workerID string) *httptest.ResponseRecorder {
			t.Helper()
			req := httptest.NewRequestWithContext(asOther, http.MethodPost, "/v1/workers/"+workerID+"/tasks/"+task.ID+"/result", strings.NewReader(`{"status":"succeeded","output":1}`))
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			return rec
		}

		if rec := report(owner); rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), `"code":"forbidden"`) {
			t.Fatalf("result for the owner's session through another credential = %d %s, want 403 forbidden", rec.Code, rec.Body)
		}
		if rec := report(other); rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), `"code":"task_not_assigned"`) {
			t.Fatalf("result through the other credential's own session = %d %s, want 409 task_not_assigned", rec.Code, rec.Body)
		}
		got := state(t, task.ID)
		if got.State != StateAssigned || got.Attempt != 1 || got.Output != nil && string(got.Output) != "null" || got.WorkerID != owner {
			t.Fatalf("task = %+v, want still assigned to %s at attempt 1 without output", got, owner)
		}
	})

	t.Run("payloads by reference", func(t *testing.T) {
		clean()
		runID := newRun(t)
		policy := Policy{MaxAttempts: 3}
		batch := StageBatch{RunID: runID, StageIndex: 0, Name: "itest-ref", Policy: policy, Inputs: []Payload{
			{Ref: "runs/r/0/0"}, {Inline: json.RawMessage(`{"small":true}`)}, {Ref: "inputs/gone"},
		}}
		if err := st.EnqueueStage(ctx, batch); err != nil {
			t.Fatal(err)
		}
		store := newMemStore(map[string]string{"runs/r/0/0": `{"big":[1,2,3]}`})
		mux := http.NewServeMux()
		Routes(mux, Deps{Registry: st, Queue: st, Waker: NewWaker(), Timing: testTiming(), MaxBodyBytes: 1 << 20,
			Payloads: store, MaxPayloadBytes: 1 << 20, Log: slog.New(slog.DiscardHandler)})
		w := register(t, []string{"itest-ref"}, 3, LifecycleLongRunning)
		claimed := claim(t, w)
		if len(claimed) != 3 {
			t.Fatalf("claimed %d tasks, want 3", len(claimed))
		}
		if claimed[0].InputRef != "runs/r/0/0" || string(claimed[0].Input) != "null" ||
			claimed[1].InputRef != "" || string(claimed[1].Input) != `{"small": true}` {
			t.Fatalf("claimed = %+v", claimed)
		}
		path := func(task Task, suffix string) string { return "/v1/workers/" + w + "/tasks/" + task.ID + "/" + suffix }
		call := func(method, path, body string) *httptest.ResponseRecorder {
			t.Helper()
			req := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
			req.ContentLength = int64(len(body))
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			return rec
		}

		// The object is gone: the task fails at once although two more attempts would be allowed.
		rec := call(http.MethodGet, path(claimed[2], "input"), "")
		if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), `"code":"payload_not_found"`) {
			t.Fatalf("input of a missing object = %d %s", rec.Code, rec.Body)
		}
		if got := state(t, claimed[2].ID); got.State != StateFailed || got.ErrorMessage != "input payload not found" || got.Attempt != 1 {
			t.Fatalf("task with a missing input = %+v, want failed at attempt 1 despite MaxAttempts 3", got)
		}

		if rec := call(http.MethodGet, path(claimed[0], "input"), ""); rec.Code != http.StatusOK || rec.Body.String() != `{"big":[1,2,3]}` {
			t.Fatalf("input = %d %q", rec.Code, rec.Body)
		}

		// The output goes by reference: PUT, then report the reference.
		bigOutput := `{"rows":[1,2,3,4]}`
		if rec := call(http.MethodPut, path(claimed[0], "output"), bigOutput); rec.Code != http.StatusCreated {
			t.Fatalf("PUT output = %d %s", rec.Code, rec.Body)
		}
		ref := "tasks/" + claimed[0].ID + "/output"
		if rec := call(http.MethodPost, path(claimed[0], "result"), `{"status":"succeeded","outputRef":"tasks/`+claimed[1].ID+`/output"}`); rec.Code != http.StatusBadRequest {
			t.Fatalf("result with another task's outputRef = %d %s, want 400", rec.Code, rec.Body)
		}
		if rec := call(http.MethodPost, path(claimed[0], "result"), `{"status":"succeeded","outputRef":"`+ref+`"}`); rec.Code != http.StatusNoContent {
			t.Fatalf("result = %d %s", rec.Code, rec.Body)
		}
		done := state(t, claimed[0].ID)
		if done.State != StateSucceeded || done.OutputRef != ref || string(done.Output) != "null" {
			t.Fatalf("task after the result = %+v, want succeeded with the output reference", done)
		}
		if got, ok := store.get(ref); !ok || got != bigOutput {
			t.Fatalf("stored output = %q (found %v)", got, ok)
		}

		// The engine sees the reference, and the pruner can find every key.
		if err := st.Complete(ctx, w, claimed[1].ID, succeed); err != nil {
			t.Fatal(err)
		}
		outputs, err := st.StageOutputs(ctx, runID, 0)
		if err != nil || len(outputs) != 2 || outputs[0].Ref != ref || outputs[1].Ref != "" || string(outputs[1].Inline) != `{"ok": true}` {
			t.Fatalf("StageOutputs = %+v, %v", outputs, err)
		}
		refs, err := st.RunPayloadRefs(ctx, []string{runID})
		slices.Sort(refs)
		if err != nil || !slices.Equal(refs, []string{"inputs/gone", "runs/r/0/0", ref}) {
			t.Fatalf("RunPayloadRefs = %v, %v", refs, err)
		}

		// A retry gives up the old output reference.
		exec(t, `UPDATE tasks SET state = 'failed' WHERE id = $1`, claimed[0].ID)
		if failed, err := st.RequeueFailedStage(ctx, runID, 0, ""); err != nil || failed != 2 {
			t.Fatalf("RequeueFailedStage = %d, %v", failed, err)
		}
		if again := state(t, claimed[0].ID); again.OutputRef != "" || again.State != StateQueued {
			t.Fatalf("re-queued task = %+v, want no output reference", again)
		}
	})

	t.Run("counts available workers", func(t *testing.T) {
		clean()
		count := func(name string) int {
			t.Helper()
			n, err := st.CountAvailableWorkers(ctx, "", "", name)
			if err != nil {
				t.Fatal(err)
			}
			return n
		}
		register(t, []string{"itest-count"}, 1, LifecycleLongRunning)
		busy := register(t, []string{"itest-count"}, 1, LifecycleLongRunning)
		register(t, []string{"itest-other"}, 1, LifecycleLongRunning)
		if got := count("itest-count"); got != 2 {
			t.Fatalf("count = %d, want 2", got)
		}
		enqueue(t, "itest-count")
		claim(t, busy)
		if got := count("itest-count"); got != 1 {
			t.Fatalf("count with one busy worker = %d, want 1", got)
		}
		if got := count("itest-none"); got != 0 {
			t.Fatalf("count for unhandled name = %d, want 0", got)
		}
	})

	if _, err := st.GetTask(ctx, "00000000-0000-0000-0000-000000000000"); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("GetTask unknown = %v", err)
	}
}

// fakeClock is a settable time source. Tests start it at millisecond precision: Postgres keeps microseconds, so a nanosecond start would not round-trip.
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

// inline wraps raw JSON inputs as inline payloads.
func inline(raws []json.RawMessage) []Payload {
	out := make([]Payload, len(raws))
	for i, raw := range raws {
		out[i] = Payload{Inline: raw}
	}
	return out
}

func TestStoreRunTaskViews(t *testing.T) {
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
		if _, err := db.ExecContext(context.Background(), `DELETE FROM pipelines WHERE namespace = 'itest-views'`); err != nil {
			t.Fatal(err)
		}
	}
	clean()
	t.Cleanup(clean)

	var runID string
	err = db.QueryRowContext(ctx, `
		WITH p AS (
			INSERT INTO pipelines (uid, namespace, name, generation, spec)
			VALUES ('11111111-1111-1111-1111-111111111111', 'itest-views', 'p', 1, '{}') RETURNING id
		)
		INSERT INTO runs (pipeline_id, scheduled_at, stages)
		SELECT id, clock_timestamp(), '[]' FROM p RETURNING id`).Scan(&runID)
	if err != nil {
		t.Fatal(err)
	}

	st := NewStore(db, time.Now, 3, Observer{}, noEvents{})
	inputs := func(n int) []Payload {
		out := make([]Payload, n)
		for i := range out {
			out[i] = Payload{Inline: json.RawMessage(`{"n":1}`)}
		}
		return out
	}
	const stage0, stage1 = 10000, 5
	if err := st.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: 0, Name: "itest-views-0", Inputs: inputs(stage0)}); err != nil {
		t.Fatal(err)
	}
	if err := st.EnqueueStage(ctx, StageBatch{RunID: runID, StageIndex: 1, Name: "itest-views-1", Inputs: inputs(stage1)}); err != nil {
		t.Fatal(err)
	}
	// Stage 0: batches 0-2499 succeeded, 2500-2999 failed, 3000-3099 assigned, 3100-3149 cancelled, the rest queued.
	// Stage 1: batch 0 succeeded, batch 1 failed, the rest queued.
	for _, q := range []string{
		`UPDATE tasks SET state = 'succeeded', finished_at = now() WHERE run_id = $1 AND (stage_index, batch_index) IN ((1, 0)) OR run_id = $1 AND stage_index = 0 AND batch_index < 2500`,
		`UPDATE tasks SET state = 'failed', finished_at = now(), error_message = 'boom' WHERE run_id = $1 AND (stage_index = 0 AND batch_index BETWEEN 2500 AND 2999 OR stage_index = 1 AND batch_index = 1)`,
		`UPDATE tasks SET state = 'assigned', attempt = 1, worker_id = gen_random_uuid(), assigned_at = now() WHERE run_id = $1 AND stage_index = 0 AND batch_index BETWEEN 3000 AND 3099`,
		`UPDATE tasks SET state = 'cancelled', finished_at = now() WHERE run_id = $1 AND stage_index = 0 AND batch_index BETWEEN 3100 AND 3149`,
	} {
		if _, err := db.ExecContext(ctx, q, runID); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("stage task counts", func(t *testing.T) {
		got, err := st.StageTaskCounts(ctx, runID)
		if err != nil {
			t.Fatal(err)
		}
		want := []StageTaskCount{
			{0, "assigned", 100}, {0, "cancelled", 50}, {0, "failed", 500}, {0, "queued", 6850}, {0, "succeeded", 2500},
			{1, "failed", 1}, {1, "queued", 3}, {1, "succeeded", 1},
		}
		if !slices.Equal(got, want) {
			t.Fatalf("StageTaskCounts = %v\nwant %v", got, want)
		}
		rows, err := db.QueryContext(ctx, `SELECT stage_index, state, count(*) FROM tasks WHERE run_id = $1 GROUP BY stage_index, state ORDER BY stage_index, state`, runID)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var direct []StageTaskCount
		for rows.Next() {
			var c StageTaskCount
			if err := rows.Scan(&c.StageIndex, &c.State, &c.Count); err != nil {
				t.Fatal(err)
			}
			direct = append(direct, c)
		}
		if !slices.Equal(got, direct) {
			t.Fatalf("StageTaskCounts = %v, direct count %v", got, direct)
		}
	})

	t.Run("pages cover every task once in stage and batch order", func(t *testing.T) {
		var all []RunTask
		f := RunTaskFilter{Limit: 500}
		pages := 0
		for {
			tasks, more, err := st.ListRunTasks(ctx, runID, f)
			if err != nil {
				t.Fatal(err)
			}
			pages++
			all = append(all, tasks...)
			if !more {
				if len(tasks) == 0 {
					t.Fatal("last page is empty")
				}
				break
			}
			if len(tasks) != 500 {
				t.Fatalf("page of %d tasks with more set", len(tasks))
			}
			last := tasks[len(tasks)-1]
			f.After = &TaskPosition{StageIndex: last.StageIndex, BatchIndex: last.BatchIndex}
		}
		if len(all) != stage0+stage1 || pages != 21 {
			t.Fatalf("%d tasks in %d pages, want %d in 21", len(all), pages, stage0+stage1)
		}
		ids := map[string]bool{}
		for i, task := range all {
			ids[task.ID] = true
			wantStage, wantBatch := 0, i
			if i >= stage0 {
				wantStage, wantBatch = 1, i-stage0
			}
			if task.StageIndex != wantStage || task.BatchIndex != wantBatch {
				t.Fatalf("task %d is stage %d batch %d, want stage %d batch %d", i, task.StageIndex, task.BatchIndex, wantStage, wantBatch)
			}
		}
		if len(ids) != stage0+stage1 {
			t.Fatalf("%d distinct ids, want %d", len(ids), stage0+stage1)
		}
		queued, assigned, failed := all[9000], all[3000], all[2500]
		if queued.State != "queued" || queued.WorkerID != "" || queued.AssignedAt != nil || queued.FinishedAt != nil || queued.ErrorMessage != "" || queued.Name != "itest-views-0" {
			t.Fatalf("queued task = %+v", queued)
		}
		if assigned.State != "assigned" || assigned.WorkerID == "" || assigned.AssignedAt == nil || assigned.FinishedAt != nil || assigned.Attempt != 1 {
			t.Fatalf("assigned task = %+v", assigned)
		}
		if failed.State != "failed" || failed.ErrorMessage != "boom" || failed.FinishedAt == nil {
			t.Fatalf("failed task = %+v", failed)
		}
	})

	count := func(t *testing.T, f RunTaskFilter) (n int, more bool) {
		t.Helper()
		f.Limit = 20000
		tasks, more, err := st.ListRunTasks(ctx, runID, f)
		if err != nil {
			t.Fatal(err)
		}
		for _, task := range tasks {
			if f.State != "" && task.State != f.State || f.StageIndex != nil && task.StageIndex != *f.StageIndex {
				t.Fatalf("task %+v does not match the filter %+v", task, f)
			}
		}
		return len(tasks), more
	}
	t.Run("filters", func(t *testing.T) {
		one := 1
		zero := 0
		for name, c := range map[string]struct {
			filter RunTaskFilter
			want   int
		}{
			"stage":               {RunTaskFilter{StageIndex: &one}, stage1},
			"state":               {RunTaskFilter{State: "failed"}, 501},
			"stage and state":     {RunTaskFilter{StageIndex: &zero, State: "failed"}, 500},
			"after the last of 0": {RunTaskFilter{After: &TaskPosition{StageIndex: 0, BatchIndex: stage0 - 1}}, stage1},
			"state after":         {RunTaskFilter{State: "queued", After: &TaskPosition{StageIndex: 0, BatchIndex: 9990}}, 9 + 3},
		} {
			if n, more := count(t, c.filter); n != c.want || more {
				t.Errorf("%s: %d tasks (more %v), want %d", name, n, more, c.want)
			}
		}
	})

	t.Run("a limit leaves more", func(t *testing.T) {
		tasks, more, err := st.ListRunTasks(ctx, runID, RunTaskFilter{State: "failed", Limit: 500})
		if err != nil || len(tasks) != 500 || !more {
			t.Fatalf("ListRunTasks = %d tasks, more %v, %v; want 500 and more", len(tasks), more, err)
		}
	})

	t.Run("unknown run is empty", func(t *testing.T) {
		const unknown = "00000000-0000-0000-0000-000000000000"
		counts, err := st.StageTaskCounts(ctx, unknown)
		tasks, more, err2 := st.ListRunTasks(ctx, unknown, RunTaskFilter{Limit: 10})
		if err != nil || err2 != nil || len(counts) != 0 || len(tasks) != 0 || more {
			t.Fatalf("counts %v (%v), tasks %v more %v (%v)", counts, err, tasks, more, err2)
		}
	})
}

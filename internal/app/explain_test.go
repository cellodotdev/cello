//go:build explain

package app

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/cellodotdev/cello/internal/pipelines"
	"github.com/cellodotdev/cello/internal/platform/authn"
	"github.com/cellodotdev/cello/internal/platform/database"
	"github.com/cellodotdev/cello/internal/workers"
)

// explainPrincipal is the credential of the calls: cluster-wide, like the engine's.
var explainPrincipal = authn.Principal{
	Username: "system:serviceaccount:cello-dev:default", Namespace: "cello-dev", ServiceAccount: "default",
	PodName: "explain-pod", PodUID: "explain", ClusterWide: true, PayloadReader: true,
}

// explainSeed fills an empty database with the shape of a busy installation: 200 pipelines (20 on a schedule that is due),
// 20,000 finished runs over seven days with 50 tasks each (1,000,000 tasks), 50 running runs with 2,500 open tasks,
// 200 workers, 10,000 bare finished tasks, 10,000 rate limit claims and 200,000 run events. Every name starts with expl-.
var explainSeed = []string{
	`INSERT INTO pipelines (uid, namespace, name, generation, spec, next_run_at, accepted)
	 SELECT gen_random_uuid(), 'expl-ns-' || (i % 10), 'expl-p-' || i, 1,
	   jsonb_build_object('stages', jsonb_build_array(
	       jsonb_build_object('name', 'expl-task-' || (i % 10), 'image', 'x'),
	       jsonb_build_object('name', 'expl-task-' || ((i + 1) % 10), 'image', 'x')))
	     || CASE WHEN i <= 20 THEN jsonb_build_object('schedule', '* * * * *') ELSE '{}'::jsonb END
	     || CASE WHEN i > 100 AND i % 5 = 0 THEN jsonb_build_object('historyLimit', jsonb_build_object('succeeded', 5, 'failed', 5)) ELSE '{}'::jsonb END,
	   CASE WHEN i <= 20 THEN now() - interval '1 minute' END, true
	 FROM generate_series(1, 200) i`,

	`INSERT INTO runs (pipeline_id, scheduled_at, state, stages, stage_index, started_at, finished_at, input, failed_tasks)
	 SELECT p.id, CASE WHEN p.n <= 20 THEN now() - interval '7 days' + (i - 1) * interval '30 seconds' END,
	   CASE WHEN i % 10 = 0 THEN 'failed' ELSE 'succeeded' END, p.spec->'stages', 2,
	   now() - interval '7 days' + (i - 1) * interval '30 seconds',
	   now() - interval '7 days' + (i - 1) * interval '30 seconds' + interval '20 seconds', '{"seed":true}',
	   CASE WHEN i % 10 = 0 THEN 1 ELSE 0 END
	 FROM generate_series(1, 20000) i
	 JOIN (SELECT id, spec, substring(name from '[0-9]+$')::int AS n FROM pipelines WHERE name LIKE 'expl-p-%') p ON p.n = 1 + (i % 200)`,

	`INSERT INTO runs (pipeline_id, state, stages, stage_index, started_at, input)
	 SELECT p.id, 'running', p.spec->'stages', 1, now() - i * interval '10 seconds', '{"seed":true}'
	 FROM generate_series(0, 49) i
	 JOIN (SELECT id, spec, substring(name from '[0-9]+$')::int AS n FROM pipelines WHERE name LIKE 'expl-p-%') p ON p.n = i + 1`,

	`INSERT INTO workers (name, task_names, capacity, lifecycle, last_seen_at, scope_namespace, scope_pipeline, principal)
	 SELECT 'expl-worker-' || i, jsonb_build_array('expl-task-' || (i % 10), 'expl-task-' || ((i + 1) % 10)), 8, 'long-running', now(),
	   CASE WHEN i % 2 = 0 THEN 'expl-ns-' || (i % 10) END, CASE WHEN i % 2 = 0 THEN 'expl-p-' || i END, 'serviceaccount:expl/w'
	 FROM generate_series(1, 200) i`,

	// Finished runs: 50 tasks each over two stages.
	`INSERT INTO tasks (name, state, input, output, attempt, run_id, stage_index, batch_index, created_at, assigned_at, finished_at,
	     max_attempts, namespace, pipeline, priority)
	 SELECT 'expl-task-' || ((abs(hashtext(r.id::text)) + j / 25) % 10),
	   CASE WHEN r.state = 'failed' AND j = 49 THEN 'failed' ELSE 'succeeded' END, '{"i":1}', '{"o":1}', 1, r.id, j / 25, j % 25,
	   r.started_at + interval '1 second', r.started_at + interval '2 seconds', r.started_at + interval '10 seconds', 3, p.namespace, p.name, 0
	 FROM runs r JOIN pipelines p ON p.id = r.pipeline_id CROSS JOIN generate_series(0, 49) j
	 WHERE r.state <> 'running'`,

	// Running runs: five finished tasks at stage 0, ten assigned and forty queued at stage 1.
	`INSERT INTO tasks (name, state, input, output, attempt, run_id, stage_index, batch_index, created_at, assigned_at, finished_at,
	     max_attempts, namespace, pipeline, priority)
	 SELECT 'expl-task-' || (j % 10), 'succeeded', '{"i":1}', '{"o":1}', 1, r.id, 0, j,
	   r.started_at, r.started_at, r.started_at + interval '5 seconds', 3, p.namespace, p.name, 0
	 FROM runs r JOIN pipelines p ON p.id = r.pipeline_id CROSS JOIN generate_series(0, 4) j
	 WHERE r.state = 'running'`,

	`INSERT INTO tasks (name, state, input, attempt, run_id, stage_index, batch_index, created_at, assigned_at, worker_id, deadline,
	     max_attempts, namespace, pipeline, priority)
	 SELECT 'expl-task-' || ((r.n + j) % 10), CASE WHEN j < 10 THEN 'assigned' ELSE 'queued' END, '{"i":1}', CASE WHEN j < 10 THEN 1 ELSE 0 END,
	   r.id, 1, j, r.started_at + j * interval '1 millisecond', CASE WHEN j < 10 THEN now() END,
	   CASE WHEN j < 10 THEN w.ids[1 + ((r.n * 10 + j) % 100)] END, CASE WHEN j < 5 THEN now() + interval '1 hour' END,
	   3, r.namespace, r.name, 0
	 FROM (SELECT r.id, r.started_at, p.namespace, p.name, substring(p.name from '[0-9]+$')::int AS n
	       FROM runs r JOIN pipelines p ON p.id = r.pipeline_id WHERE r.state = 'running') r
	 CROSS JOIN generate_series(0, 49) j
	 CROSS JOIN (SELECT array_agg(id ORDER BY substring(name from '[0-9]+$')::int) AS ids FROM workers WHERE name LIKE 'expl-worker-%'
	             AND substring(name from '[0-9]+$')::int <= 100) w`,

	`INSERT INTO tasks (name, state, input, output, attempt, created_at, assigned_at, finished_at)
	 SELECT 'expl-bare-' || (i % 5), 'succeeded', '{}', '{}', 1, now() - i * interval '10 seconds', now() - i * interval '10 seconds',
	   now() - i * interval '10 seconds' + interval '1 second'
	 FROM generate_series(1, 10000) i`,

	`INSERT INTO task_claims (name, claimed_at, expires_at, namespace, pipeline)
	 SELECT 'expl-task-' || (i % 10), now() - (i % 3600) * interval '1 second', now() + interval '1 hour' - (i % 7200) * interval '1 second',
	   'expl-ns-' || (i % 10), 'expl-p-' || (1 + i % 200)
	 FROM generate_series(1, 10000) i`,

	`INSERT INTO run_events (run_id, type, at, detail)
	 SELECT r.id, (ARRAY['run_started', 'stage_queued', 'task_assigned', 'task_released', 'run_finished'])[1 + j % 5],
	   r.started_at + j * interval '1 second', '{}'
	 FROM (SELECT id, started_at FROM runs WHERE state <> 'running') r CROSS JOIN generate_series(0, 9) j`,

	`INSERT INTO stage_queues (name, namespace, pipeline, paused_until, pause_count)
	 SELECT 'expl-task-' || i, 'expl-ns-' || i, 'expl-p-' || i, now() + interval '1 hour', 1 FROM generate_series(1, 5) i`,

	`ANALYZE`,
}

const explainClean = `
	DELETE FROM pipelines WHERE name LIKE 'expl-p-%' OR namespace LIKE 'expl-%';
	DELETE FROM tasks WHERE name LIKE 'expl-%';
	DELETE FROM workers WHERE name LIKE 'expl-%';
	DELETE FROM task_claims WHERE name LIKE 'expl-%';
	DELETE FROM stage_queues WHERE name LIKE 'expl-%'`

// TestExplainQueries runs every query of the pipeline and worker stores once against a seeded database of about a million
// tasks. Before each call it executes SELECT 'explain:<group>/<Method>[/<variant>]'; with auto_explain logging every
// statement (scripts/db-explain.sh), the Postgres log then holds the plan of each query behind its marker. The groups are
// claim, list, prune and write.
func TestExplainQueries(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Fatal("DATABASE_URL is required")
	}
	ctx := authn.WithPrincipal(t.Context(), explainPrincipal)
	db, err := database.Open(ctx, url, database.Pool{MaxOpen: 4, MaxIdle: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := database.Migrate(ctx, db, "up", io.Discard); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, explainClean); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	for i, q := range explainSeed {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("seed statement %d: %v", i, err)
		}
	}
	var tasks int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM tasks WHERE name LIKE 'expl-%'`).Scan(&tasks); err != nil {
		t.Fatal(err)
	}
	t.Logf("seeded %d tasks in %s", tasks, time.Since(start).Round(time.Second))

	// scripts/db-explain.sh starts Postgres with auto_explain loaded but off, so that the seeding is not logged; switch it on
	// for the calls. Without that setting (another database) the markers simply have no plans behind them.
	var loaded sql.NullString
	if err := db.QueryRowContext(ctx, `SELECT current_setting('auto_explain.log_min_duration', true)`).Scan(&loaded); err == nil && loaded.Valid {
		for _, q := range []string{`ALTER SYSTEM SET auto_explain.log_min_duration = 0`, `SELECT pg_reload_conf()`} {
			if _, err := db.ExecContext(ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(time.Second)
	}

	runs := pipelines.NewStore(db, time.Now)
	queue := workers.NewStore(db, time.Now, 3, workers.Observer{Log: slog.New(slog.DiscardHandler)}, runEvents{store: runs})
	stages := stageQueue{store: queue}

	mark := func(label string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, fmt.Sprintf("SELECT 'explain:%s'", label)); err != nil {
			t.Fatal(err)
		}
	}
	call := func(label string, f func() error) {
		t.Helper()
		mark(label)
		if err := f(); err != nil {
			t.Errorf("%s: %v", label, err)
		}
	}
	str := func(query string, args ...any) string {
		t.Helper()
		var s string
		if err := db.QueryRowContext(ctx, query, args...).Scan(&s); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		return s
	}

	failedRun := str(`SELECT id::text FROM runs WHERE state = 'failed' ORDER BY started_at DESC LIMIT 1`)
	succeededRun := str(`SELECT id::text FROM runs WHERE state = 'succeeded' ORDER BY started_at LIMIT 1`)
	runningRun := str(`SELECT id::text FROM runs WHERE state = 'running' ORDER BY started_at LIMIT 1`)
	runningRun2 := str(`SELECT id::text FROM runs WHERE state = 'running' ORDER BY started_at DESC LIMIT 1`)
	runningRun3 := str(`SELECT id::text FROM runs WHERE state = 'running' ORDER BY started_at OFFSET 10 LIMIT 1`)
	namespace := str(`SELECT p.namespace FROM runs r JOIN pipelines p ON p.id = r.pipeline_id WHERE r.id = $1`, succeededRun)
	pipeline := str(`SELECT p.name FROM runs r JOIN pipelines p ON p.id = r.pipeline_id WHERE r.id = $1`, succeededRun)
	assignedWorker := str(`SELECT worker_id::text FROM tasks WHERE state = 'assigned' AND name LIKE 'expl-%' LIMIT 1`)
	assignedTask := str(`SELECT id::text FROM tasks WHERE state = 'assigned' AND worker_id = $1 LIMIT 1`, assignedWorker)
	unscopedWorker := str(`SELECT id::text FROM workers WHERE name = 'expl-worker-1'`)
	scopedWorker := str(`SELECT id::text FROM workers WHERE name = 'expl-worker-2'`)
	freshWorker := str(`SELECT id::text FROM workers WHERE name = 'expl-worker-101'`)
	sched := time.Now()

	// claim
	for _, w := range []struct{ name, id string }{{"unscoped", unscopedWorker}, {"scoped", scopedWorker}, {"idle", freshWorker}} {
		call("claim/Claim/"+w.name, func() error { _, _, err := queue.Claim(ctx, w.id); return err })
	}

	// list
	call("list/List/all", func() error { _, err := runs.List(ctx, ""); return err })
	call("list/List/namespace", func() error { _, err := runs.List(ctx, namespace); return err })
	call("list/GetPipeline", func() error { _, err := runs.GetPipeline(ctx, namespace, pipeline); return err })
	call("list/DuePipelines", func() error { _, err := runs.DuePipelines(ctx, sched); return err })
	call("list/RunningRuns", func() error { _, err := runs.RunningRuns(ctx); return err })
	call("list/PipelineStats", func() error { _, err := runs.PipelineStats(ctx); return err })
	call("list/GetRun", func() error { _, err := runs.GetRun(ctx, succeededRun); return err })
	call("list/ListEvents", func() error { _, _, err := runs.ListEvents(ctx, succeededRun, 0, 100); return err })
	call("list/ListEvents/after", func() error { _, _, err := runs.ListEvents(ctx, succeededRun, 3, 100); return err })
	week := sched.Add(-7 * 24 * time.Hour)
	day := sched.Add(-24 * time.Hour)
	var cursor *pipelines.RunPosition
	if page, _, err := runs.ListRuns(ctx, pipelines.RunFilter{Limit: 50}); err == nil && len(page) > 0 {
		cursor = &pipelines.RunPosition{StartedAt: page[len(page)-1].StartedAt, ID: page[len(page)-1].ID}
	} else {
		t.Fatalf("ListRuns: %v", err)
	}
	for _, v := range []struct {
		name string
		f    pipelines.RunFilter
	}{
		{"none", pipelines.RunFilter{Limit: 50}},
		{"namespace", pipelines.RunFilter{Namespace: namespace, Limit: 50}},
		{"pipeline", pipelines.RunFilter{Namespace: namespace, Pipeline: pipeline, Limit: 50}},
		{"state", pipelines.RunFilter{State: "failed", Limit: 50}},
		{"pipeline-state", pipelines.RunFilter{Namespace: namespace, Pipeline: pipeline, State: "succeeded", Limit: 50}},
		{"started-window", pipelines.RunFilter{StartedAfter: &week, StartedBefore: &day, Limit: 50}},
		{"cursor", pipelines.RunFilter{Before: cursor, Limit: 50}},
	} {
		call("list/ListRuns/"+v.name, func() error { _, _, err := runs.ListRuns(ctx, v.f); return err })
	}
	call("list/WorkerSession", func() error { _, err := queue.WorkerSession(ctx, assignedWorker); return err })
	call("list/ActivePauses", func() error { _, err := queue.ActivePauses(ctx); return err })
	yes := true
	for _, v := range []struct {
		name string
		f    workers.WorkerFilter
	}{
		{"none", workers.WorkerFilter{}},
		{"task", workers.WorkerFilter{TaskName: "expl-task-3"}},
		{"namespace", workers.WorkerFilter{Namespace: "expl-ns-2"}},
		{"available", workers.WorkerFilter{Available: &yes, TaskName: "expl-task-3"}},
	} {
		call("list/ListWorkers/"+v.name, func() error { _, err := queue.ListWorkers(ctx, v.f); return err })
	}
	call("list/GetTask", func() error { _, err := queue.GetTask(ctx, assignedTask); return err })
	call("list/AssignedTask", func() error { _, err := queue.AssignedTask(ctx, assignedWorker, assignedTask); return err })
	call("list/StageProgress", func() error { _, err := queue.StageProgress(ctx, runningRun, 1); return err })
	call("list/StageProgress/finished", func() error { _, err := queue.StageProgress(ctx, succeededRun, 1); return err })
	call("list/StageTaskCounts", func() error { _, err := queue.StageTaskCounts(ctx, succeededRun); return err })
	stage1 := 1
	for _, v := range []struct {
		name string
		f    workers.RunTaskFilter
	}{
		{"none", workers.RunTaskFilter{Limit: 100}},
		{"stage", workers.RunTaskFilter{StageIndex: &stage1, Limit: 100}},
		{"state", workers.RunTaskFilter{State: "succeeded", Limit: 100}},
		{"cursor", workers.RunTaskFilter{After: &workers.TaskPosition{StageIndex: 0, BatchIndex: 10}, Limit: 100}},
	} {
		call("list/ListRunTasks/"+v.name, func() error { _, _, err := queue.ListRunTasks(ctx, succeededRun, v.f); return err })
	}
	call("list/StageOutputs", func() error { _, err := queue.StageOutputs(ctx, succeededRun, 0); return err })
	ids := make([]string, 0, 20)
	rows, err := db.QueryContext(ctx, `SELECT id::text FROM runs WHERE state <> 'running' ORDER BY started_at LIMIT 20`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	rows.Close()
	call("list/RunPayloadRefs", func() error { _, err := queue.RunPayloadRefs(ctx, ids); return err })
	call("list/CountAvailableWorkers", func() error {
		_, err := queue.CountAvailableWorkers(ctx, namespace, pipeline, "expl-task-3")
		return err
	})
	call("list/StageDemand", func() error { _, err := stages.StageDemand(ctx); return err })
	call("list/ActiveTasksByWorker", func() error {
		_, err := queue.ActiveTasksByWorker(ctx, []string{"expl-task-1", "expl-task-2", "expl-task-3", "expl-task-4"})
		return err
	})
	call("list/QueueStats/all", func() error { _, err := queue.QueueStats(ctx, ""); return err })
	call("list/QueueStats/namespace", func() error { _, err := queue.QueueStats(ctx, namespace); return err })

	// prune
	cutoff := sched.Add(-72 * time.Hour)
	call("prune/PrunableRuns", func() error { _, err := runs.PrunableRuns(ctx, nil, 100); return err })
	var prunable []pipelines.PrunableRun
	call("prune/PrunableRuns/cutoff", func() (err error) { prunable, err = runs.PrunableRuns(ctx, &cutoff, 100); return err })
	call("prune/PruneTasks", func() error { _, err := queue.PruneTasks(ctx, sched.Add(-time.Hour), 100); return err })
	call("prune/PruneClaims", func() error { _, err := queue.PruneClaims(ctx); return err })
	call("prune/ExpireWorkers", func() error { _, err := queue.ExpireWorkers(ctx, time.Hour); return err })
	call("prune/TimeOutTasks", func() error { _, err := queue.TimeOutTasks(ctx); return err })
	call("prune/CancelFinishedRunTasks", func() error { _, err := queue.CancelFinishedRunTasks(ctx); return err })
	victims := make([]string, 0, len(prunable))
	for _, r := range prunable {
		victims = append(victims, r.ID)
	}
	call("prune/DeleteRuns", func() error { _, err := runs.DeleteRuns(ctx, victims); return err })

	// write
	call("write/Upsert", func() error {
		return runs.Upsert(ctx, pipelines.Pipeline{UID: "55555555-5555-5555-5555-555555555555", Namespace: "expl-ns-1", Name: "expl-extra", Generation: 1,
			Spec: json.RawMessage(`{"stages":[{"name":"expl-task-1","image":"x"}]}`)})
	})
	call("write/TriggerRun", func() error {
		_, _, err := runs.TriggerRun(ctx, "expl-ns-1", "expl-extra", pipelines.TriggerOptions{Input: json.RawMessage(`{}`)})
		return err
	})
	due, err := runs.DuePipelines(ctx, sched)
	if err != nil || len(due) == 0 {
		t.Fatalf("DuePipelines = %d, %v", len(due), err)
	}
	call("write/StartRun", func() error {
		_, _, err := runs.StartRun(ctx, due[0].ID, *due[0].NextRunAt, sched.Add(time.Minute), true, time.Hour, "")
		return err
	})
	call("write/AdvanceRun", func() error { return runs.AdvanceRun(ctx, runningRun, 1, 0) })
	call("write/FinishRun", func() error { _, err := runs.FinishRun(ctx, runningRun2, pipelines.RunSucceeded, "", 0); return err })
	call("write/CancelRun", func() error { _, _, err := runs.CancelRun(ctx, runningRun3); return err })
	call("write/RecordEmptyStage", func() error { return runs.RecordEmptyStage(ctx, runningRun, 2, "expl-task-1") })
	call("write/AppendEvents", func() error {
		return database.InTx(ctx, db, func(tx *sql.Tx) error {
			return runs.AppendEvents(ctx, tx, time.Now(), []pipelines.Event{{RunID: runningRun, Type: pipelines.EventTaskAssigned}})
		})
	})
	call("write/RequeueFailedStage", func() error { _, err := queue.RequeueFailedStage(ctx, failedRun, 1, ""); return err })
	call("write/RetryRun", func() error { _, err := runs.RetryRun(ctx, failedRun, 1, ""); return err })
	call("write/EnqueueStage", func() error {
		return queue.EnqueueStage(ctx, workers.StageBatch{RunID: runningRun, StageIndex: 2, Name: "expl-task-1", Namespace: namespace, Pipeline: pipeline,
			Policy: workers.Policy{MaxAttempts: 3}, Inputs: []workers.Payload{{Inline: json.RawMessage(`{}`)}, {Inline: json.RawMessage(`{}`)}}})
	})
	call("write/Enqueue", func() error { _, err := queue.Enqueue(ctx, "expl-bare-1", json.RawMessage(`{}`)); return err })
	call("write/Heartbeat", func() error {
		_, err := queue.Heartbeat(ctx, assignedWorker, []string{assignedTask}, time.Minute)
		return err
	})
	call("write/Complete", func() error {
		return queue.Complete(ctx, assignedWorker, assignedTask, workers.Result{State: workers.StateSucceeded, Output: json.RawMessage(`{}`)})
	})
	var registered string
	call("write/Register", func() (err error) {
		registered, err = queue.Register(ctx, workers.Registration{Name: "expl-worker-new", TaskNames: []string{"expl-task-1"}, Capacity: 2,
			Lifecycle: workers.LifecycleLongRunning, Principal: explainPrincipal.Subject()})
		return err
	})
	call("write/Drain", func() error { return queue.Drain(ctx, registered) })
	call("write/Deregister", func() error { return queue.Deregister(ctx, registered) })
	call("write/CancelRunTasks", func() error { return queue.CancelRunTasks(ctx, runningRun2) })
	call("write/Delete", func() error { return runs.Delete(ctx, "expl-ns-1", "expl-extra") })
}

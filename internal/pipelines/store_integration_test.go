//go:build integration

package pipelines

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/cellodotdev/cello/internal/platform/database"
)

func TestStore(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Fatal("DATABASE_URL is required for integration tests")
	}
	ctx := t.Context()
	db, err := database.Open(ctx, url, database.Pool{MaxOpen: 10, MaxIdle: 5})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() }) // runs after the row cleanup below (LIFO)
	if err := database.Migrate(ctx, db, "up", io.Discard); err != nil {
		t.Fatal(err)
	}

	clean := func() {
		if _, err := db.ExecContext(context.Background(), `DELETE FROM pipelines WHERE namespace LIKE 'itest-%'`); err != nil {
			t.Fatal(err)
		}
	}
	clean()
	t.Cleanup(clean)

	st := NewStore(db, time.Now)
	const uid = "11111111-1111-1111-1111-111111111111"
	two := []byte(`{"stages":[{"name":"a","image":"x"},{"name":"b","image":"y"}]}`)
	three := []byte(`{"stages":[{"name":"a","image":"x"},{"name":"b","image":"y"},{"name":"c","image":"z"}]}`)

	if err := st.Upsert(ctx, Pipeline{UID: uid, Namespace: "itest-b", Name: "beta", Generation: 1, Spec: two}); err != nil {
		t.Fatal(err)
	}
	if err := st.Upsert(ctx, Pipeline{UID: uid, Namespace: "itest-a", Name: "alpha", Generation: 1, Spec: two}); err != nil {
		t.Fatal(err)
	}
	// Second upsert of the same pipeline updates in place.
	if err := st.Upsert(ctx, Pipeline{UID: uid, Namespace: "itest-a", Name: "alpha", Generation: 2, Spec: three}); err != nil {
		t.Fatal(err)
	}

	all, err := st.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	var got []Pipeline
	for _, p := range all {
		if strings.HasPrefix(p.Namespace, "itest-") {
			got = append(got, p)
		}
	}
	if len(got) != 2 || got[0].Namespace != "itest-a" || got[1].Namespace != "itest-b" {
		t.Fatalf("List = %+v", got)
	}
	if got[0].Generation != 2 || got[0].StageCount != 3 {
		t.Fatalf("alpha = generation %d stageCount %d, want 2 and 3", got[0].Generation, got[0].StageCount)
	}
	if got[1].Generation != 1 || got[1].StageCount != 2 {
		t.Fatalf("beta = generation %d stageCount %d, want 1 and 2", got[1].Generation, got[1].StageCount)
	}

	inA, err := st.List(ctx, "itest-a")
	if err != nil || len(inA) != 1 || inA[0].Name != "alpha" {
		t.Fatalf("List(itest-a) = %+v, %v; want only alpha", inA, err)
	}
	if none, err := st.List(ctx, "itest-none"); err != nil || len(none) != 0 {
		t.Fatalf("List(itest-none) = %+v, %v; want none", none, err)
	}

	// GetPipeline returns the stages, the next run and the Accepted condition the last Upsert wrote.
	next := time.Now().Add(time.Hour).Truncate(time.Microsecond)
	accepted := Acceptance{Status: "False", Reason: "InvalidSchedule", Message: "bad cron"}
	if err := st.Upsert(ctx, Pipeline{UID: uid, Namespace: "itest-a", Name: "alpha", Generation: 3, Spec: three, NextRunAt: &next, Acceptance: accepted}); err != nil {
		t.Fatal(err)
	}
	alpha, err := st.GetPipeline(ctx, "itest-a", "alpha")
	if err != nil {
		t.Fatal(err)
	}
	if alpha.Generation != 3 || alpha.StageCount != 3 || alpha.NextRunAt == nil || !alpha.NextRunAt.Equal(next) || alpha.Acceptance != accepted || !strings.Contains(string(alpha.Spec), `"c"`) {
		t.Fatalf("GetPipeline = %+v", alpha)
	}
	if err := st.Upsert(ctx, Pipeline{UID: uid, Namespace: "itest-a", Name: "alpha", Generation: 3, Spec: three, NextRunAt: &next, Acceptance: Acceptance{Status: "True", Reason: "Recorded", Message: "ok"}}); err != nil {
		t.Fatal(err)
	}
	if alpha, err = st.GetPipeline(ctx, "itest-a", "alpha"); err != nil || alpha.Acceptance != (Acceptance{Status: "True", Reason: "Recorded", Message: "ok"}) {
		t.Fatalf("GetPipeline after a second Upsert = %+v, %v", alpha.Acceptance, err)
	}
	if _, err := st.GetPipeline(ctx, "itest-a", "nope"); !errors.Is(err, ErrPipelineNotFound) {
		t.Fatalf("GetPipeline of an unknown pipeline: err = %v, want ErrPipelineNotFound", err)
	}
	// A pipeline recorded before the migration has no acceptance yet.
	if _, err := db.ExecContext(ctx, `
		INSERT INTO pipelines (uid, namespace, name, generation, spec) VALUES ($1, 'itest-a', 'legacy', 1, $2)`, uid, string(two)); err != nil {
		t.Fatal(err)
	}
	legacy, err := st.GetPipeline(ctx, "itest-a", "legacy")
	if err != nil || legacy.Acceptance.Status != "Unknown" || legacy.Acceptance.Reason != "NotReconciled" || legacy.NextRunAt != nil {
		t.Fatalf("GetPipeline of a legacy row = %+v, %v; want Unknown/NotReconciled", legacy, err)
	}

	if err := st.Delete(ctx, "itest-a", "alpha"); err != nil {
		t.Fatal(err)
	}
	if err := st.Delete(ctx, "itest-a", "alpha"); err != nil {
		t.Fatalf("second delete: %v", err)
	}
}

func TestStoreRuns(t *testing.T) {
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
		if _, err := db.ExecContext(context.Background(), `DELETE FROM pipelines WHERE namespace LIKE 'itest-%'`); err != nil {
			t.Fatal(err)
		}
	}
	clean()
	t.Cleanup(clean)

	st := NewStore(db, time.Now)
	const uid = "11111111-1111-1111-1111-111111111111"
	spec := []byte(`{"schedule":"*/3 * * * *","stages":[{"name":"a","image":"x"},{"name":"b","image":"y"}]}`)
	otherSpec := []byte(`{"schedule":"*/5 * * * *","stages":[{"name":"a","image":"x"}]}`)
	tick := time.Date(2026, 12, 5, 12, 3, 0, 0, time.UTC)
	later := tick.Add(3 * time.Minute)

	upsert := func(t *testing.T, name string, spec []byte, next *time.Time) {
		t.Helper()
		if err := st.Upsert(ctx, Pipeline{UID: uid, Namespace: "itest-runs", Name: name, Generation: 1, Spec: spec, NextRunAt: next}); err != nil {
			t.Fatal(err)
		}
	}
	due := func(t *testing.T, now time.Time) map[string]Pipeline {
		t.Helper()
		ps, err := st.DuePipelines(ctx, now)
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]Pipeline{}
		for _, p := range ps {
			if p.Namespace == "itest-runs" {
				out[p.Name] = p
			}
		}
		return out
	}

	t.Run("upsert keeps a pending tick while the schedule is unchanged", func(t *testing.T) {
		clean()
		upsert(t, "keep", spec, &tick)
		upsert(t, "keep", spec, &later)
		if p, ok := due(t, tick)["keep"]; !ok || !p.NextRunAt.Equal(tick) {
			t.Fatalf("due = %+v, want the original tick %v", p, tick)
		}
		upsert(t, "keep", otherSpec, &later)
		if _, ok := due(t, tick)["keep"]; ok {
			t.Fatal("changed schedule kept the old tick")
		}
		if p, ok := due(t, later)["keep"]; !ok || !p.NextRunAt.Equal(later) {
			t.Fatalf("due = %+v, want the new tick %v", p, later)
		}
	})

	t.Run("runs get a deadline from runTimeout", func(t *testing.T) {
		clean()
		clock := &testClock{t: time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)}
		cs := NewStore(db, clock.Now)
		timeoutSpec := []byte(`{"schedule":"*/3 * * * *","runTimeout":"90s","stages":[{"name":"a","image":"x"}]}`)
		if err := cs.Upsert(ctx, Pipeline{UID: uid, Namespace: "itest-runs", Name: "timeout", Generation: 1, Spec: timeoutSpec, NextRunAt: &tick}); err != nil {
			t.Fatal(err)
		}
		var pipelineID string
		if err := db.QueryRowContext(ctx, `SELECT id FROM pipelines WHERE namespace = 'itest-runs' AND name = 'timeout'`).Scan(&pipelineID); err != nil {
			t.Fatal(err)
		}
		if _, _, err := cs.StartRun(ctx, pipelineID, tick, later, true, 90*time.Second, ""); err != nil {
			t.Fatal(err)
		}
		triggered, created, err := cs.TriggerRun(ctx, "itest-runs", "timeout", TriggerOptions{Input: json.RawMessage(`null`), IdempotencyKey: ""})
		if err != nil || !created {
			t.Fatalf("TriggerRun = %+v, %v, %v", triggered, created, err)
		}
		running, err := cs.RunningRuns(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var withDeadline int
		for _, run := range running {
			if run.Namespace != "itest-runs" {
				continue
			}
			if run.Deadline == nil || !run.Deadline.Equal(clock.Now().Add(90*time.Second)) {
				t.Fatalf("run %s deadline = %v, want %v", run.ID, run.Deadline, clock.Now().Add(90*time.Second))
			}
			withDeadline++
		}
		if withDeadline != 2 {
			t.Fatalf("runs with a deadline = %d, want 2 (scheduled and triggered)", withDeadline)
		}
	})

	t.Run("suspended pipelines start no run and keep no tick", func(t *testing.T) {
		clean()
		suspended := []byte(`{"schedule":"*/3 * * * *","suspend":true,"stages":[{"name":"a","image":"x"}]}`)
		resumed := []byte(`{"schedule":"*/3 * * * *","suspend":false,"stages":[{"name":"a","image":"x"}]}`)
		p := func(t *testing.T) Pipeline {
			t.Helper()
			return due(t, later.Add(24*time.Hour))["sp"]
		}

		upsert(t, "sp", resumed, &tick)
		first, created, err := st.TriggerRun(ctx, "itest-runs", "sp", TriggerOptions{Input: json.RawMessage(`null`), IdempotencyKey: "k"})
		if err != nil || !created {
			t.Fatalf("TriggerRun before suspension = %+v, %v, %v", first, created, err)
		}

		// Suspending clears the tick (the reconciler passes none) and no schedule makes the pipeline due.
		upsert(t, "sp", suspended, nil)
		if got := due(t, later.Add(24*time.Hour)); len(got) != 0 {
			t.Fatalf("due while suspended = %+v, want none", got)
		}
		// Even a stale tick on a suspended spec is not due.
		if _, err := db.ExecContext(ctx, `UPDATE pipelines SET next_run_at = $1 WHERE namespace = 'itest-runs' AND name = 'sp'`, tick); err != nil {
			t.Fatal(err)
		}
		if got := due(t, later.Add(24*time.Hour)); len(got) != 0 {
			t.Fatalf("due with a stale tick while suspended = %+v, want none", got)
		}
		// Suspending again clears the stale tick even though the schedule is unchanged.
		upsert(t, "sp", suspended, nil)
		var cleared bool
		if err := db.QueryRowContext(ctx, `SELECT next_run_at IS NULL FROM pipelines WHERE namespace = 'itest-runs' AND name = 'sp'`).Scan(&cleared); err != nil || !cleared {
			t.Fatalf("tick cleared = %v, %v; want the stale tick removed by the suspending upsert", cleared, err)
		}

		running, err := st.RunningRuns(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var found bool
		for _, r := range running {
			found = found || r.ID == first.ID
		}
		if !found {
			t.Fatal("the run started before the suspension is no longer running")
		}

		if _, _, err := st.TriggerRun(ctx, "itest-runs", "sp", TriggerOptions{Input: json.RawMessage(`null`)}); !errors.Is(err, ErrPipelineSuspended) {
			t.Fatalf("TriggerRun while suspended = %v, want ErrPipelineSuspended", err)
		}
		if _, _, err := st.TriggerRun(ctx, "itest-runs", "sp", TriggerOptions{Input: json.RawMessage(`null`), IdempotencyKey: "new"}); !errors.Is(err, ErrPipelineSuspended) {
			t.Fatalf("TriggerRun with a new key while suspended = %v, want ErrPipelineSuspended", err)
		}
		again, created, err := st.TriggerRun(ctx, "itest-runs", "sp", TriggerOptions{Input: json.RawMessage(`null`), IdempotencyKey: "k"})
		if err != nil || created || again.ID != first.ID {
			t.Fatalf("repeat of the idempotency key while suspended = %+v, %v, %v; want the existing run", again, created, err)
		}

		// Resuming takes the tick the reconciler computes for the first cron time after the resume.
		upsert(t, "sp", resumed, &later)
		if got := due(t, tick); len(got) != 0 {
			t.Fatalf("due at the missed tick after resuming = %+v, want none", got)
		}
		if got := p(t); got.NextRunAt == nil || !got.NextRunAt.Equal(later) {
			t.Fatalf("after resuming: %+v, want due at %v", got, later)
		}
		if _, _, err := st.TriggerRun(ctx, "itest-runs", "sp", TriggerOptions{Input: json.RawMessage(`null`)}); err != nil {
			t.Fatalf("TriggerRun after resuming = %v", err)
		}
	})

	t.Run("concurrency key deduplicates running runs", func(t *testing.T) {
		clean()
		upsert(t, "ck", spec, nil)
		upsert(t, "other", spec, nil)
		// A second replica: its own pool, the same database.
		db2, err := database.Open(ctx, os.Getenv("DATABASE_URL"), database.Pool{MaxOpen: 5, MaxIdle: 2})
		if err != nil {
			t.Fatal(err)
		}
		defer db2.Close()
		stores := []*Store{st, NewStore(db2, time.Now)}
		input := json.RawMessage(`null`)

		for round := range 10 {
			key := fmt.Sprintf("user-%d", round)
			type outcome struct {
				run     Run
				created bool
				err     error
			}
			outcomes := make([]outcome, 8)
			var wg sync.WaitGroup
			for i := range outcomes {
				wg.Go(func() {
					outcomes[i].run, outcomes[i].created, outcomes[i].err = stores[i%2].TriggerRun(ctx, "itest-runs", "ck", TriggerOptions{Input: input, ConcurrencyKey: key})
				})
			}
			wg.Wait()
			created := 0
			for _, o := range outcomes {
				if o.err != nil {
					t.Fatalf("round %d: TriggerRun = %v", round, o.err)
				}
				if o.created {
					created++
				}
				if o.run.ID != outcomes[0].run.ID {
					t.Fatalf("round %d: runs %s and %s for one key", round, o.run.ID, outcomes[0].run.ID)
				}
			}
			if created != 1 {
				t.Fatalf("round %d: %d triggers created a run, want exactly 1", round, created)
			}
		}

		// The key is released when the run finishes.
		first, created, err := st.TriggerRun(ctx, "itest-runs", "ck", TriggerOptions{Input: input, ConcurrencyKey: "reuse"})
		if err != nil || !created {
			t.Fatalf("TriggerRun = %+v, %v, %v", first, created, err)
		}
		if _, err := st.FinishRun(ctx, first.ID, RunSucceeded, "", 0); err != nil {
			t.Fatal(err)
		}
		second, created, err := st.TriggerRun(ctx, "itest-runs", "ck", TriggerOptions{Input: input, ConcurrencyKey: "reuse"})
		if err != nil || !created || second.ID == first.ID {
			t.Fatalf("TriggerRun after the run finished = %+v, %v, %v; want a new run", second, created, err)
		}

		// Different keys, other pipelines and runs without a key run in parallel.
		for _, tc := range []struct{ name, key string }{{"ck", "a"}, {"ck", "b"}, {"ck", ""}, {"ck", ""}, {"other", "reuse"}} {
			if _, created, err := st.TriggerRun(ctx, "itest-runs", tc.name, TriggerOptions{Input: input, ConcurrencyKey: tc.key}); err != nil || !created {
				t.Fatalf("TriggerRun(%s, %q) created = %v, err = %v; want a new run", tc.name, tc.key, created, err)
			}
		}
	})

	t.Run("pruning", func(t *testing.T) {
		clean()
		now := time.Now()
		cutoff := now.Add(-7 * 24 * time.Hour)
		input := json.RawMessage(`null`)
		started := func(t *testing.T, pipeline, key string) Run {
			t.Helper()
			run, created, err := st.TriggerRun(ctx, "itest-runs", pipeline, TriggerOptions{Input: input, IdempotencyKey: key})
			if err != nil || !created {
				t.Fatalf("TriggerRun = %+v, %v, %v", run, created, err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO tasks (name, input, run_id, stage_index, batch_index) VALUES ('itest-prune', 'null', $1, 0, 0)`, run.ID); err != nil {
				t.Fatal(err)
			}
			return run
		}
		finish := func(t *testing.T, run Run, state string, age time.Duration) {
			t.Helper()
			if _, err := st.FinishRun(ctx, run.ID, state, "", 0); err != nil {
				t.Fatal(err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE runs SET finished_at = $2 WHERE id = $1`, run.ID, now.Add(-age)); err != nil {
				t.Fatal(err)
			}
		}
		exists := func(t *testing.T, id string) bool {
			t.Helper()
			var n int
			if err := db.QueryRowContext(ctx, `SELECT count(*) FROM runs WHERE id = $1`, id).Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n == 1
		}
		tasksOf := func(t *testing.T, id string) int {
			t.Helper()
			var n int
			if err := db.QueryRowContext(ctx, `SELECT count(*) FROM tasks WHERE run_id = $1`, id).Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n
		}
		prune := func(t *testing.T, cutoff *time.Time) int {
			t.Helper()
			total := 0
			for {
				runs, err := st.PrunableRuns(ctx, cutoff, 3)
				if err != nil {
					t.Fatal(err)
				}
				ids := make([]string, len(runs))
				for i, run := range runs {
					ids[i] = run.ID
				}
				n, err := st.DeleteRuns(ctx, ids)
				if err != nil {
					t.Fatal(err)
				}
				total += n
				if len(ids) < 3 {
					return total
				}
			}
		}

		t.Run("deletes old finished runs with their tasks and spares running and recent runs", func(t *testing.T) {
			clean()
			upsert(t, "age", spec, nil)
			old := started(t, "age", "old")
			recent := started(t, "age", "recent")
			failedOld := started(t, "age", "failed-old")
			running := started(t, "age", "running")
			if _, err := db.ExecContext(ctx, `UPDATE runs SET started_at = $2 WHERE id = $1`, running.ID, now.Add(-8*24*time.Hour)); err != nil {
				t.Fatal(err)
			}
			finish(t, old, RunSucceeded, 8*24*time.Hour)
			finish(t, recent, RunSucceeded, 6*24*time.Hour)
			finish(t, failedOld, RunFailed, 9*24*time.Hour)

			if n := prune(t, &cutoff); n != 2 {
				t.Fatalf("pruned %d runs, want the two old finished ones", n)
			}
			if exists(t, old.ID) || exists(t, failedOld.ID) || tasksOf(t, old.ID) != 0 || tasksOf(t, failedOld.ID) != 0 {
				t.Fatal("an old finished run or its tasks survived")
			}
			if !exists(t, recent.ID) || !exists(t, running.ID) || tasksOf(t, running.ID) != 1 {
				t.Fatal("a recent or running run was pruned")
			}
			if n := prune(t, nil); n != 0 {
				t.Fatalf("pruned %d runs without a cutoff, want none", n)
			}
		})

		t.Run("historyLimit keeps the newest runs of an outcome and ignores their age", func(t *testing.T) {
			clean()
			limited := []byte(`{"historyLimit":{"succeeded":5},"stages":[{"name":"a","image":"x"}]}`)
			upsert(t, "limit", limited, nil)
			var succeeded []Run
			for i := range 8 {
				run := started(t, "limit", fmt.Sprintf("s%d", i))
				finish(t, run, RunSucceeded, time.Duration(100-i)*24*time.Hour) // i = 7 is the newest
				succeeded = append(succeeded, run)
			}
			failedOld := started(t, "limit", "failed-old")
			finish(t, failedOld, RunFailed, 30*24*time.Hour)
			failedNew := started(t, "limit", "failed-new")
			finish(t, failedNew, RunCancelled, time.Hour)

			n := prune(t, &cutoff)
			if n != 4 {
				t.Fatalf("pruned %d runs, want the 3 oldest succeeded runs and the old failed run", n)
			}
			for i, run := range succeeded {
				if want := i >= 3; exists(t, run.ID) != want {
					t.Fatalf("succeeded run %d exists = %v, want %v (the 5 newest are kept although all are older than the cutoff)", i, !want, want)
				}
			}
			if exists(t, failedOld.ID) || !exists(t, failedNew.ID) {
				t.Fatal("the failed outcome without a limit must follow the retention age")
			}
		})

		t.Run("failed limit counts failed and cancelled runs", func(t *testing.T) {
			clean()
			limited := []byte(`{"historyLimit":{"failed":1},"stages":[{"name":"a","image":"x"}]}`)
			upsert(t, "failed-limit", limited, nil)
			first := started(t, "failed-limit", "f1")
			finish(t, first, RunFailed, 3*time.Hour)
			second := started(t, "failed-limit", "f2")
			finish(t, second, RunCancelled, 2*time.Hour)
			ok := started(t, "failed-limit", "ok")
			finish(t, ok, RunSucceeded, 24*time.Hour)

			if n := prune(t, nil); n != 1 || exists(t, first.ID) || !exists(t, second.ID) || !exists(t, ok.ID) {
				t.Fatalf("pruned %d runs; want only the older of the two failed/cancelled runs, and the succeeded run kept without a cutoff", n)
			}
		})

		t.Run("a pruned run's idempotency key starts a new run", func(t *testing.T) {
			clean()
			upsert(t, "key", spec, nil)
			run := started(t, "key", "reusable")
			finish(t, run, RunSucceeded, 8*24*time.Hour)
			if n := prune(t, &cutoff); n != 1 {
				t.Fatalf("pruned %d runs, want 1", n)
			}
			again, created, err := st.TriggerRun(ctx, "itest-runs", "key", TriggerOptions{Input: input, IdempotencyKey: "reusable"})
			if err != nil || !created || again.ID == run.ID {
				t.Fatalf("TriggerRun with the pruned run's key = %+v, %v, %v; want a new run", again, created, err)
			}
		})
	})

	t.Run("a run keeps the reference of an input in object storage", func(t *testing.T) {
		clean()
		upsert(t, "ref", spec, nil)
		run, created, err := st.TriggerRun(ctx, "itest-runs", "ref", TriggerOptions{Input: json.RawMessage(`null`), InputRef: "inputs/abc"})
		if err != nil || !created {
			t.Fatalf("TriggerRun = %+v, %v, %v", run, created, err)
		}
		running, err := st.RunningRuns(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var found bool
		for _, r := range running {
			if r.ID == run.ID {
				found = true
				if r.InputRef != "inputs/abc" || string(r.Input) != "null" {
					t.Fatalf("RunningRuns run = input %s, ref %q; want null and inputs/abc", r.Input, r.InputRef)
				}
			}
		}
		if !found {
			t.Fatal("run is not running")
		}
		if _, err := st.FinishRun(ctx, run.ID, RunSucceeded, "", 0); err != nil {
			t.Fatal(err)
		}
		cutoff := time.Now().Add(time.Hour)
		prunable, err := st.PrunableRuns(ctx, &cutoff, 10)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range prunable {
			if p.ID == run.ID && p.InputRef != "inputs/abc" {
				t.Fatalf("PrunableRun = %+v, want the input reference for the pruner", p)
			}
		}
	})

	t.Run("trigger stores the priority", func(t *testing.T) {
		clean()
		upsert(t, "prio", spec, nil)
		run, created, err := st.TriggerRun(ctx, "itest-runs", "prio", TriggerOptions{Input: json.RawMessage(`null`), Priority: -5})
		if err != nil || !created || run.Priority != -5 {
			t.Fatalf("TriggerRun = %+v, %v, %v; want priority -5", run, created, err)
		}
		running, err := st.RunningRuns(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range running {
			if r.ID == run.ID && r.Priority != -5 {
				t.Fatalf("RunningRuns priority = %d, want -5", r.Priority)
			}
		}
	})

	t.Run("pipeline without a valid schedule is never due", func(t *testing.T) {
		clean()
		upsert(t, "unscheduled", []byte(`{"stages":[{"name":"a","image":"x"}]}`), nil)
		if got := due(t, later.Add(24*time.Hour)); len(got) != 0 {
			t.Fatalf("due = %+v, want none", got)
		}
	})

	t.Run("start run honours the concurrency policy", func(t *testing.T) {
		clean()
		upsert(t, "p", spec, &tick)
		p := due(t, tick)["p"]

		runID, taken, err := st.StartRun(ctx, p.ID, tick, later, false, 0, "")
		if err != nil || !taken || runID == "" {
			t.Fatalf("first StartRun = %q, %v, %v; want a run", runID, taken, err)
		}
		// The same tick cannot be taken twice.
		if _, taken, err := st.StartRun(ctx, p.ID, tick, later, false, 0, ""); err != nil || taken {
			t.Fatalf("stale StartRun taken = %v, err = %v; want not taken", taken, err)
		}

		skipped, taken, err := st.StartRun(ctx, p.ID, later, later.Add(3*time.Minute), false, 0, "")
		if err != nil || !taken || skipped != "" {
			t.Fatalf("Forbid StartRun = %q, %v, %v; want taken without a run", skipped, taken, err)
		}
		second, taken, err := st.StartRun(ctx, p.ID, later.Add(3*time.Minute), later.Add(6*time.Minute), true, 0, "")
		if err != nil || !taken || second == "" || second == runID {
			t.Fatalf("Allow StartRun = %q, %v, %v; want a second run", second, taken, err)
		}

		running, err := st.RunningRuns(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var mine []Run
		for _, r := range running {
			if r.Namespace == "itest-runs" {
				mine = append(mine, r)
			}
		}
		if len(mine) != 2 || mine[0].ID != runID || len(mine[0].Stages) != 2 || mine[0].Stages[1].Name != "b" {
			t.Fatalf("RunningRuns = %+v", mine)
		}

		if err := st.AdvanceRun(ctx, runID, 0, 2); err != nil {
			t.Fatal(err)
		}
		if err := st.AdvanceRun(ctx, runID, 0, 5); err != nil { // stale: no-op
			t.Fatal(err)
		}
		if _, err := st.FinishRun(ctx, runID, RunFailed, "boom", 1); err != nil {
			t.Fatal(err)
		}
		if _, err := st.FinishRun(ctx, runID, RunSucceeded, "", 7); err != nil { // already finished: no-op
			t.Fatal(err)
		}

		listed, _, err := st.ListRuns(ctx, RunFilter{Limit: 50})
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		byID := map[string]Run{}
		for _, r := range listed {
			if r.Namespace == "itest-runs" {
				ids = append(ids, r.ID)
				byID[r.ID] = r
			}
		}
		if len(ids) != 2 || ids[0] != second || ids[1] != runID {
			t.Fatalf("ListRuns ids = %v, want newest first [%s %s]", ids, second, runID)
		}
		first := byID[runID]
		if first.State != RunFailed || first.ErrorMessage != "boom" || first.StageIndex != 1 || first.FinishedAt == nil || first.FailedTasks != 3 {
			t.Fatalf("finished run = %+v, want failedTasks 3 (2 from the advance, 1 from the finish; the stale advance and the second finish add nothing)", first)
		}
		if r := byID[second]; r.State != RunRunning || r.FinishedAt != nil || r.ErrorMessage != "" {
			t.Fatalf("running run = %+v", r)
		}
	})

	t.Run("trigger run", func(t *testing.T) {
		clean()
		upsert(t, "p", spec, &tick)
		upsert(t, "q", spec, nil)
		null := json.RawMessage("null")
		input := json.RawMessage(`{"template":"welcome"}`)

		if _, _, err := st.TriggerRun(ctx, "itest-runs", "missing", TriggerOptions{Input: null, IdempotencyKey: ""}); !errors.Is(err, ErrPipelineNotFound) {
			t.Fatalf("missing pipeline err = %v, want ErrPipelineNotFound", err)
		}

		// Two keyless triggers both start although the first still runs under the default Forbid policy.
		first, created, err := st.TriggerRun(ctx, "itest-runs", "p", TriggerOptions{Input: input, IdempotencyKey: ""})
		if err != nil || !created {
			t.Fatalf("first trigger = %+v, %v, %v", first, created, err)
		}
		second, created, err := st.TriggerRun(ctx, "itest-runs", "p", TriggerOptions{Input: input, IdempotencyKey: ""})
		if err != nil || !created || second.ID == first.ID {
			t.Fatalf("second trigger = %+v, %v, %v", second, created, err)
		}
		for _, r := range []Run{first, second} {
			if r.State != RunRunning || r.ScheduledAt != nil || len(r.Stages) != 2 {
				t.Fatalf("triggered run = %+v", r)
			}
		}

		keyed, created, err := st.TriggerRun(ctx, "itest-runs", "p", TriggerOptions{Input: input, IdempotencyKey: "key-1"})
		if err != nil || !created {
			t.Fatalf("keyed trigger = %+v, %v, %v", keyed, created, err)
		}
		again, created, err := st.TriggerRun(ctx, "itest-runs", "p", TriggerOptions{Input: json.RawMessage(`{"template":"other"}`), IdempotencyKey: "key-1"})
		if err != nil || created || again.ID != keyed.ID {
			t.Fatalf("repeated key = %+v, %v, %v; want run %s", again, created, err, keyed.ID)
		}
		other, created, err := st.TriggerRun(ctx, "itest-runs", "q", TriggerOptions{Input: null, IdempotencyKey: "key-1"})
		if err != nil || !created || other.ID == keyed.ID {
			t.Fatalf("key on another pipeline = %+v, %v, %v", other, created, err)
		}

		p := due(t, tick)["p"]
		scheduledID, taken, err := st.StartRun(ctx, p.ID, tick, later, true, 0, "")
		if err != nil || !taken || scheduledID == "" {
			t.Fatalf("StartRun = %q, %v, %v", scheduledID, taken, err)
		}
		running, err := st.RunningRuns(ctx)
		if err != nil {
			t.Fatal(err)
		}
		inputs := map[string]string{}
		for _, r := range running {
			if r.Namespace == "itest-runs" {
				inputs[r.ID] = string(r.Input)
			}
		}
		var decoded struct{ Template string }
		if err := json.Unmarshal([]byte(inputs[first.ID]), &decoded); err != nil || decoded.Template != "welcome" {
			t.Fatalf("triggered run input = %s, %v", inputs[first.ID], err)
		}
		if got := inputs[scheduledID]; got != "null" {
			t.Fatalf("scheduled run input = %s, want null", got)
		}

		got, err := st.GetRun(ctx, first.ID)
		if err != nil || got.ID != first.ID || got.ScheduledAt != nil || got.Name != "p" {
			t.Fatalf("GetRun = %+v, %v", got, err)
		}
		if _, err := st.GetRun(ctx, "00000000-0000-0000-0000-000000000000"); !errors.Is(err, ErrRunNotFound) {
			t.Fatalf("GetRun unknown err = %v, want ErrRunNotFound", err)
		}

		listed, _, err := st.ListRuns(ctx, RunFilter{Limit: 50})
		if err != nil {
			t.Fatal(err)
		}
		triggered := 0
		for _, r := range listed {
			if r.Namespace == "itest-runs" && r.ScheduledAt == nil {
				triggered++
			}
		}
		if triggered != 4 {
			t.Fatalf("ListRuns returned %d triggered runs, want 4", triggered)
		}
	})
}

// testClock is a settable time source.
type testClock struct{ t time.Time }

func (c *testClock) Now() time.Time { return c.t }

func TestStorePipelineStatsMetrics(t *testing.T) {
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
		if _, err := db.ExecContext(context.Background(), `DELETE FROM pipelines WHERE namespace LIKE 'itest-%'`); err != nil {
			t.Fatal(err)
		}
	}
	clean()
	t.Cleanup(clean)

	st := NewStore(db, time.Now)
	next := time.Now().Add(time.Hour).Truncate(time.Second)
	spec := []byte(`{"schedule":"0 * * * *","stages":[{"name":"a","image":"x"}]}`)
	if err := st.Upsert(ctx, Pipeline{UID: "11111111-1111-1111-1111-111111111111", Namespace: "itest-stats", Name: "p", Generation: 1, Spec: spec, NextRunAt: &next}); err != nil {
		t.Fatal(err)
	}
	input := json.RawMessage(`null`)
	for range 2 {
		run, _, err := st.TriggerRun(ctx, "itest-stats", "p", TriggerOptions{Input: input})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.FinishRun(ctx, run.ID, RunSucceeded, "", 0); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := st.TriggerRun(ctx, "itest-stats", "p", TriggerOptions{Input: input}); err != nil {
		t.Fatal(err)
	}
	var lastFinished time.Time
	if err := db.QueryRowContext(ctx, `SELECT max(r.finished_at) FROM runs r JOIN pipelines p ON p.id = r.pipeline_id
		WHERE p.namespace = 'itest-stats' AND r.state = 'succeeded'`).Scan(&lastFinished); err != nil {
		t.Fatal(err)
	}

	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)
	if err := m.Refresh(ctx, st); err != nil {
		t.Fatal(err)
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	value := func(name string) float64 {
		for _, f := range families {
			if f.GetName() != name {
				continue
			}
			for _, metric := range f.GetMetric() {
				labels := map[string]string{}
				for _, l := range metric.GetLabel() {
					labels[l.GetName()] = l.GetValue()
				}
				if labels["namespace"] == "itest-stats" && labels["pipeline"] == "p" {
					return metric.GetGauge().GetValue()
				}
			}
		}
		t.Fatalf("no %s series for itest-stats/p", name)
		return 0
	}
	if got, want := value("cello_schedule_next_run_timestamp_seconds"), float64(next.Unix()); got != want {
		t.Errorf("cello_schedule_next_run_timestamp_seconds = %v, want %v", got, want)
	}
	if got, want := value("cello_pipeline_last_success_timestamp_seconds"), unixSeconds(lastFinished); got != want {
		t.Errorf("cello_pipeline_last_success_timestamp_seconds = %v, want %v", got, want)
	}
	if got := value("cello_runs_running"); got != 1 {
		t.Errorf("cello_runs_running = %v, want 1", got)
	}

	var startedAt time.Time
	if err := db.QueryRowContext(ctx, `SELECT min(r.started_at) FROM runs r JOIN pipelines p ON p.id = r.pipeline_id
		WHERE p.namespace = 'itest-stats' AND r.state = 'running'`).Scan(&startedAt); err != nil {
		t.Fatal(err)
	}
	if got, want := value("cello_runs_oldest_running_start_timestamp_seconds"), unixSeconds(startedAt); got != want {
		t.Errorf("cello_runs_oldest_running_start_timestamp_seconds = %v, want %v", got, want)
	}

	// A pipeline without a running run has no oldest start.
	if err := st.Upsert(ctx, Pipeline{UID: "22222222-2222-2222-2222-222222222222", Namespace: "itest-stats", Name: "idle", Generation: 1, Spec: spec}); err != nil {
		t.Fatal(err)
	}
	stats, err := st.PipelineStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, stat := range stats {
		if stat.Namespace != "itest-stats" {
			continue
		}
		seen[stat.Name] = true
		switch stat.Name {
		case "p":
			if stat.OldestRunningAt == nil || !stat.OldestRunningAt.Equal(startedAt) {
				t.Errorf("p OldestRunningAt = %v, want %v", stat.OldestRunningAt, startedAt)
			}
		case "idle":
			if stat.OldestRunningAt != nil {
				t.Errorf("idle OldestRunningAt = %v, want nil", stat.OldestRunningAt)
			}
		}
	}
	if !seen["p"] || !seen["idle"] {
		t.Errorf("PipelineStats rows for itest-stats = %v, want p and idle", seen)
	}
}

func TestStoreRunEvents(t *testing.T) {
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
		if _, err := db.ExecContext(context.Background(), `DELETE FROM pipelines WHERE namespace LIKE 'itest-%'`); err != nil {
			t.Fatal(err)
		}
	}
	clean()
	t.Cleanup(clean)

	st := NewStore(db, time.Now)
	spec := []byte(`{"stages":[{"name":"a","image":"x"}]}`)
	if err := st.Upsert(ctx, Pipeline{UID: "11111111-1111-1111-1111-111111111111", Namespace: "itest-events", Name: "p", Generation: 1, Spec: spec}); err != nil {
		t.Fatal(err)
	}
	run, _, err := st.TriggerRun(ctx, "itest-events", "p", TriggerOptions{Input: json.RawMessage(`null`)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.FinishRun(ctx, run.ID, RunFailed, "boom", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := st.FinishRun(ctx, run.ID, RunSucceeded, "", 0); err != nil { // already finished: no event
		t.Fatal(err)
	}

	t.Run("lists events in order with paging", func(t *testing.T) {
		first, more, err := st.ListEvents(ctx, run.ID, 0, 1)
		if err != nil || !more || len(first) != 1 || first[0].Type != EventRunStarted || string(first[0].Detail) != `{"trigger": "api"}` {
			t.Fatalf("ListEvents(limit 1) = %+v, %v, %v; want run_started and more", first, more, err)
		}
		rest, more, err := st.ListEvents(ctx, run.ID, first[0].Seq, 10)
		if err != nil || more || len(rest) != 1 || rest[0].Type != EventRunFinished || rest[0].Seq <= first[0].Seq {
			t.Fatalf("ListEvents(after) = %+v, %v, %v; want only run_finished", rest, more, err)
		}
		var detail map[string]any
		if err := json.Unmarshal(rest[0].Detail, &detail); err != nil || detail["state"] != RunFailed || detail["error"] != "boom" || detail["failed_tasks"] != float64(2) {
			t.Fatalf("run_finished detail = %v, %v", detail, err)
		}
	})

	t.Run("unknown run", func(t *testing.T) {
		if _, _, err := st.ListEvents(ctx, "22222222-2222-2222-2222-222222222222", 0, 10); !errors.Is(err, ErrRunNotFound) {
			t.Fatalf("ListEvents of an unknown run = %v, want ErrRunNotFound", err)
		}
	})

	t.Run("a reader waits for a writer that already took a seq", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		if err := st.AppendEvents(ctx, tx, time.Now(), []Event{{RunID: run.ID, Type: EventTaskAssigned}}); err != nil {
			t.Fatal(err)
		}
		type result struct {
			events []StoredEvent
			err    error
		}
		done := make(chan result, 1)
		go func() {
			events, _, err := st.ListEvents(ctx, run.ID, 0, 100)
			done <- result{events, err}
		}()
		select {
		case r := <-done:
			t.Fatalf("ListEvents returned %+v, %v while a writer with a seq was uncommitted", r.events, r.err)
		case <-time.After(300 * time.Millisecond):
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		r := <-done
		if r.err != nil || len(r.events) != 3 || r.events[2].Type != EventTaskAssigned {
			t.Fatalf("ListEvents after the commit = %+v, %v; want the late event included", r.events, r.err)
		}
	})

	t.Run("deleting a run deletes its events", func(t *testing.T) {
		n, err := st.DeleteRuns(ctx, []string{run.ID})
		if err != nil || n != 1 {
			t.Fatalf("DeleteRuns = %d, %v", n, err)
		}
		var left int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM run_events WHERE run_id = $1`, run.ID).Scan(&left); err != nil || left != 0 {
			t.Fatalf("%d events left after the run was deleted (err %v)", left, err)
		}
	})
}

func TestStoreListRuns(t *testing.T) {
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
		if _, err := db.ExecContext(context.Background(), `DELETE FROM pipelines WHERE namespace LIKE 'itest-list-%'`); err != nil {
			t.Fatal(err)
		}
	}
	clean()
	t.Cleanup(clean)

	st := NewStore(db, time.Now)
	spec := []byte(`{"stages":[{"name":"a","image":"x"}]}`)
	for _, p := range []struct{ namespace, name string }{{"itest-list-a", "list-one"}, {"itest-list-a", "list-two"}, {"itest-list-b", "list-one"}} {
		if err := st.Upsert(ctx, Pipeline{UID: "11111111-1111-1111-1111-111111111111", Namespace: p.namespace, Name: p.name, Generation: 1, Spec: spec}); err != nil {
			t.Fatal(err)
		}
	}

	// Years before any real run, so that the time range filters also select only these runs among the
	// dev database's.
	base := time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC)
	hour := func(n int) time.Time { return base.Add(time.Duration(n) * time.Hour) }
	type seeded struct {
		id, namespace, pipeline, state string
		startedAt                      time.Time
	}
	seed := []seeded{
		{"00000000-0000-7000-8000-000000000001", "itest-list-a", "list-one", RunRunning, hour(0)},
		{"00000000-0000-7000-8000-000000000002", "itest-list-a", "list-one", RunFailed, hour(1)},
		{"00000000-0000-7000-8000-000000000003", "itest-list-a", "list-one", RunSucceeded, hour(2)},
		{"00000000-0000-7000-8000-000000000004", "itest-list-a", "list-two", RunFailed, hour(2)}, // same start as run 3
		{"00000000-0000-7000-8000-000000000005", "itest-list-a", "list-two", RunCancelled, hour(3)},
		{"00000000-0000-7000-8000-000000000006", "itest-list-b", "list-one", RunFailed, hour(4)},
		{"00000000-0000-7000-8000-000000000007", "itest-list-b", "list-one", RunRunning, hour(5)},
		{"00000000-0000-7000-8000-000000000008", "itest-list-a", "list-two", RunSucceeded, hour(6)},
	}
	inSeed := map[string]bool{}
	for _, r := range seed {
		inSeed[r.id] = true
		_, err := db.ExecContext(ctx, `
			INSERT INTO runs (id, pipeline_id, state, stages, started_at, finished_at)
			SELECT $1::uuid, p.id, $2::text, p.spec->'stages', $3::timestamptz, CASE WHEN $2::text = 'running' THEN NULL ELSE $3::timestamptz END
			FROM pipelines p WHERE p.namespace = $4 AND p.name = $5`,
			r.id, r.state, r.startedAt, r.namespace, r.pipeline)
		if err != nil {
			t.Fatal(err)
		}
	}

	// walk pages through every run matching f, three at a time, and returns the ids of the seeded ones in
	// the order served. A run served twice fails the test.
	walk := func(t *testing.T, f RunFilter) []string {
		t.Helper()
		f.Limit = 3
		var ids []string
		seen := map[string]bool{}
		for {
			runs, more, err := st.ListRuns(ctx, f)
			if err != nil {
				t.Fatal(err)
			}
			if len(runs) > f.Limit || more && len(runs) != f.Limit {
				t.Fatalf("page of %d runs with limit %d (more %v)", len(runs), f.Limit, more)
			}
			for _, r := range runs {
				if seen[r.ID] {
					t.Fatalf("run %s served twice", r.ID)
				}
				seen[r.ID] = true
				if inSeed[r.ID] {
					ids = append(ids, r.ID)
				}
			}
			if !more {
				return ids
			}
			last := runs[len(runs)-1]
			f.Before = &RunPosition{StartedAt: last.StartedAt, ID: last.ID}
		}
	}
	// want lists the ids of the seeded runs satisfying keep, newest first.
	want := func(keep func(seeded) bool) []string {
		var chosen []seeded
		for _, r := range seed {
			if keep(r) {
				chosen = append(chosen, r)
			}
		}
		slices.SortFunc(chosen, func(a, b seeded) int {
			if c := b.startedAt.Compare(a.startedAt); c != 0 {
				return c
			}
			return strings.Compare(b.id, a.id)
		})
		ids := make([]string, len(chosen))
		for i, r := range chosen {
			ids[i] = r.id
		}
		return ids
	}

	after, before := hour(3), hour(2)
	tests := []struct {
		name   string
		filter RunFilter
		keep   func(seeded) bool
	}{
		{"namespace", RunFilter{Namespace: "itest-list-a"}, func(r seeded) bool { return r.namespace == "itest-list-a" }},
		{"pipeline", RunFilter{Pipeline: "list-one"}, func(r seeded) bool { return r.pipeline == "list-one" }},
		{"state", RunFilter{State: RunFailed}, func(r seeded) bool { return r.state == RunFailed }},
		{"startedAfter includes the instant", RunFilter{StartedAfter: &after}, func(r seeded) bool { return !r.startedAt.Before(after) }},
		{"startedBefore excludes the instant", RunFilter{StartedBefore: &before}, func(r seeded) bool { return r.startedAt.Before(before) }},
		{"all filters", RunFilter{Namespace: "itest-list-a", Pipeline: "list-two", State: RunFailed, StartedAfter: ptr(hour(1)), StartedBefore: ptr(hour(3))},
			func(r seeded) bool {
				return r.namespace == "itest-list-a" && r.pipeline == "list-two" && r.state == RunFailed && r.startedAt.Before(hour(3)) && !r.startedAt.Before(hour(1))
			}},
		{"namespace and pipeline", RunFilter{Namespace: "itest-list-b", Pipeline: "list-one"}, func(r seeded) bool { return r.namespace == "itest-list-b" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, expected := walk(t, tt.filter), want(tt.keep)
			if !slices.Equal(got, expected) {
				t.Fatalf("ids = %v\nwant  %v", got, expected)
			}
		})
	}

	t.Run("a filter without matches is empty", func(t *testing.T) {
		runs, more, err := st.ListRuns(ctx, RunFilter{Namespace: "itest-list-none", Limit: 3})
		if err != nil || len(runs) != 0 || more {
			t.Fatalf("ListRuns = %d runs, more %v, %v", len(runs), more, err)
		}
	})
}

// TestStoreListRunsPlans logs the plan of each filter shape of GET /v1/runs with sequential scans
// disabled, and fails when a plan reads the runs table sequentially: the indexes of the migration must
// serve every shape.
func TestStoreListRunsPlans(t *testing.T) {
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

	// The planner chooses by table statistics, so the plans are taken over 60,000 runs of 20 pipelines that
	// every subtest's transaction creates and rolls back.
	const seedPlanData = `
		INSERT INTO pipelines (uid, namespace, name, generation, spec)
		SELECT '11111111-1111-1111-1111-111111111111', 'itest-plan-' || n, 'p-' || p, 1, '{"stages":[]}'
		FROM generate_series(1, 5) n, generate_series(1, 4) p;
		INSERT INTO runs (pipeline_id, state, stages, started_at)
		SELECT p.id, (ARRAY['running', 'succeeded', 'succeeded', 'succeeded', 'failed', 'cancelled'])[1 + floor(random() * 6)::int],
			'[]', now() - random() * interval '30 days'
		FROM pipelines p, generate_series(1, 3000) WHERE p.namespace LIKE 'itest-plan-%';
		ANALYZE runs;
		ANALYZE pipelines`
	to := time.Now().Add(-5 * 24 * time.Hour)
	from := to.Add(-5 * 24 * time.Hour)
	tests := []struct {
		name   string
		filter RunFilter
	}{
		{"no filter", RunFilter{Limit: 50}},
		{"namespace and pipeline", RunFilter{Namespace: "itest-plan-1", Pipeline: "p-1", Limit: 50}},
		{"namespace", RunFilter{Namespace: "itest-plan-1", Limit: 50}},
		{"pipeline name", RunFilter{Pipeline: "p-1", Limit: 50}},
		{"namespace and state", RunFilter{Namespace: "itest-plan-1", State: RunFailed, Limit: 50}},
		{"state", RunFilter{State: RunFailed, Limit: 50}},
		{"namespace, pipeline and state", RunFilter{Namespace: "itest-plan-1", Pipeline: "p-1", State: RunFailed, Limit: 50}},
		{"time range", RunFilter{StartedAfter: &from, StartedBefore: &to, Before: &RunPosition{StartedAt: to, ID: "11111111-1111-1111-1111-111111111111"}, Limit: 50}},
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, seedPlanData); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `SET LOCAL enable_seqscan = off`); err != nil {
		t.Fatal(err)
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			query, args := runListQuery(tt.filter)
			rows, err := tx.QueryContext(ctx, "EXPLAIN "+query, args...)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			var plan []string
			for rows.Next() {
				var line string
				if err := rows.Scan(&line); err != nil {
					t.Fatal(err)
				}
				plan = append(plan, line)
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			text := strings.Join(plan, "\n")
			t.Logf("%s:\n%s", tt.name, text)
			if strings.Contains(text, "Seq Scan on runs") {
				t.Fatalf("plan reads runs sequentially:\n%s", text)
			}
		})
	}
}

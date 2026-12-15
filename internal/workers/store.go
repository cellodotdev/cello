package workers

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/cellodotdev/cello/internal/platform/database"
)

// Store persists workers and tasks in Postgres.
type Store struct {
	db          *sql.DB
	now         func() time.Time
	maxAttempts int // deliveries before a lost task fails, unless its stage allows more
	obs         Observer
	events      RunEvents
}

// NewStore returns a Store backed by db. now supplies the time of every state change and deadline;
// a task released as lost fails after max(its stage's attempts, maxAttempts) deliveries. obs receives
// what happened to tasks after each transaction committed; events receives the run events of task changes
// inside their transactions.
func NewStore(db *sql.DB, now func() time.Time, maxAttempts int, obs Observer, events RunEvents) *Store {
	return &Store{db: db, now: now, maxAttempts: maxAttempts, obs: obs, events: events}
}

// notify tells listeners that tasks became assignable. Inside tx it fires on commit.
func notify(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, `SELECT pg_notify($1, '')`, NotifyChannel); err != nil {
		return fmt.Errorf("notify: %w", err)
	}
	return nil
}

// Register stores a new worker session and returns its id.
func (s *Store) Register(ctx context.Context, r Registration) (string, error) {
	names, err := json.Marshal(r.TaskNames)
	if err != nil {
		return "", fmt.Errorf("workers: register: %w", err)
	}
	var scopeNamespace, scopePipeline sql.Null[string]
	if r.Scope != nil {
		scopeNamespace, scopePipeline = sql.Null[string]{V: r.Scope.Namespace, Valid: true}, sql.Null[string]{V: r.Scope.Pipeline, Valid: true}
	}
	var id string
	err = s.db.QueryRowContext(ctx, `
		INSERT INTO workers (name, task_names, capacity, lifecycle, protocol_version, scope_namespace, scope_pipeline, principal)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING id`,
		r.Name, names, r.Capacity, r.Lifecycle, r.ProtocolVersion, scopeNamespace, scopePipeline, r.Principal).Scan(&id)
	if err != nil {
		return "", fmt.Errorf("workers: register: %w", err)
	}
	s.obs.registered(ctx, id, r)
	return id, nil
}

// WorkerSession returns the credential subject and the scope the worker registered with; the principal is ""
// for a session from before authentication. ErrWorkerNotFound for an unknown worker.
func (s *Store) WorkerSession(ctx context.Context, workerID string) (Session, error) {
	var session Session
	var scopeNamespace, scopePipeline sql.Null[string]
	err := s.db.QueryRowContext(ctx, `SELECT coalesce(principal, ''), scope_namespace, scope_pipeline FROM workers WHERE id = $1`, workerID).
		Scan(&session.Principal, &scopeNamespace, &scopePipeline)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return Session{}, ErrWorkerNotFound
	case err != nil:
		return Session{}, fmt.Errorf("workers: worker session: %w", err)
	}
	if scopeNamespace.Valid {
		session.Scope = &Scope{Namespace: scopeNamespace.V, Pipeline: scopePipeline.V}
	}
	return session, nil
}

// Heartbeat marks the worker alive and releases tasks assigned to it for longer than
// lostAfter whose id is not in activeTaskIDs. stop lists the ids of activeTaskIDs that are no longer
// assigned to the worker (cancelled, timed out or released); it is empty, never nil, when there are none.
// It returns ErrWorkerNotFound for an unknown worker.
func (s *Store) Heartbeat(ctx context.Context, workerID string, activeTaskIDs []string, lostAfter time.Duration) (stop []string, err error) {
	if activeTaskIDs == nil {
		activeTaskIDs = []string{}
	}
	active, err := json.Marshal(activeTaskIDs)
	if err != nil {
		return nil, fmt.Errorf("workers: heartbeat: %w", err)
	}
	stop = []string{}
	var released []releasedTask
	err = database.InTx(ctx, s.db, func(tx *sql.Tx) error {
		now := s.now()
		res, err := tx.ExecContext(ctx, `UPDATE workers SET last_seen_at = $2 WHERE id = $1`, workerID, now)
		if err != nil {
			return fmt.Errorf("touch worker: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("touch worker: %w", err)
		}
		if n == 0 {
			return ErrWorkerNotFound
		}
		released, err = releaseLost(ctx, tx, s.maxAttempts, now, `
			SELECT id, worker_id, attempt FROM tasks
			WHERE state = 'assigned'
			  AND worker_id = $3
			  AND assigned_at < $2::timestamptz - make_interval(secs => $4)
			  AND id::text NOT IN (SELECT jsonb_array_elements_text($5::jsonb))
			FOR UPDATE`, workerID, lostAfter.Seconds(), active)
		if err != nil {
			return fmt.Errorf("release lost deliveries: %w", err)
		}
		if len(released) > 0 {
			if err := s.appendEvents(ctx, tx, releasedEvents(releaseSessionLost, released)); err != nil {
				return err
			}
			if err := notify(ctx, tx); err != nil {
				return err
			}
		}

		rows, err := tx.QueryContext(ctx, `
			SELECT a.id FROM jsonb_array_elements_text($1::jsonb) WITH ORDINALITY AS a(id, ordinality)
			WHERE NOT EXISTS (
				SELECT 1 FROM tasks t WHERE t.id = a.id::uuid AND t.worker_id = $2 AND t.state = 'assigned')
			ORDER BY a.ordinality`, active, workerID)
		if err != nil {
			return fmt.Errorf("list stopped tasks: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				return fmt.Errorf("list stopped tasks: scan: %w", err)
			}
			stop = append(stop, id)
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("list stopped tasks: %w", err)
		}
		return nil
	})
	if errors.Is(err, ErrWorkerNotFound) {
		return nil, err
	}
	if err != nil {
		return nil, fmt.Errorf("workers: heartbeat: %w", err)
	}
	s.obs.released(ctx, releaseSessionLost, released)
	return stop, nil
}

// notifyRun wakes the run engine when the task just moved to a final state failed the run (failed)
// or was the last open task of its stage. Two last tasks finishing concurrently may both skip it;
// the engine's tick covers that.
func notifyRun(ctx context.Context, tx *sql.Tx, taskID, runID string, stageIndex int, failed bool) error {
	_, err := tx.ExecContext(ctx, `
		SELECT pg_notify($1, $6::text)
		WHERE $5::boolean OR NOT EXISTS (
			SELECT 1 FROM tasks
			WHERE run_id = $2 AND stage_index = $3 AND state IN ('queued', 'assigned') AND id <> $4)`,
		RunNotifyChannel, runID, stageIndex, taskID, failed, runID)
	if err != nil {
		return fmt.Errorf("notify run: %w", err)
	}
	return nil
}

// removedWorker is a worker a DELETE took out of the registry.
type removedWorker struct {
	ID, Name  string
	TaskNames []string
	Lifecycle string
}

// removeWorkers runs a DELETE of workers that returns task_names and lifecycle of each deleted row.
func removeWorkers(ctx context.Context, tx *sql.Tx, query string, args ...any) ([]removedWorker, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []removedWorker
	for rows.Next() {
		var w removedWorker
		var names []byte
		if err := rows.Scan(&w.ID, &w.Name, &names, &w.Lifecycle); err != nil {
			return nil, fmt.Errorf("scan: %w", err)
		}
		if err := json.Unmarshal(names, &w.TaskNames); err != nil {
			return nil, fmt.Errorf("task names: %w", err)
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

// releaseLost puts the assigned tasks selected by lostSQL, which must select id and worker_id of the
// tasks it locks, back in the queue, or fails them when their attempts are spent. It returns the released
// tasks. lostSQL may use $2 (now); its own parameters, lostArgs, are $3 and up.
func releaseLost(ctx context.Context, tx *sql.Tx, maxAttempts int, now time.Time, lostSQL string, lostArgs ...any) ([]releasedTask, error) {
	return queryReleased(ctx, tx, `
		WITH lost AS (`+lostSQL+`)
		UPDATE tasks t SET
			state         = CASE WHEN t.attempt >= GREATEST(t.max_attempts, $1) THEN 'failed' ELSE 'queued' END,
			error_message = CASE WHEN t.attempt >= GREATEST(t.max_attempts, $1) THEN 'worker lost' END,
			finished_at   = CASE WHEN t.attempt >= GREATEST(t.max_attempts, $1) THEN $2::timestamptz END,
			worker_id     = NULL,
			assigned_at   = NULL,
			deadline      = NULL,
			updated_at    = $2
		FROM lost WHERE t.id = lost.id
		RETURNING `+releasedColumns, append([]any{maxAttempts, now}, lostArgs...)...)
}

// releasedColumns are the columns scanReleased reads from an UPDATE of tasks t joined with lost.
const releasedColumns = `t.id, t.name, t.state, lost.attempt, lost.worker_id, t.run_id, t.namespace, t.pipeline, t.stage_index, t.batch_index`

func queryReleased(ctx context.Context, tx *sql.Tx, query string, args ...any) ([]releasedTask, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []releasedTask
	for rows.Next() {
		var t releasedTask
		var runID, namespace, pipeline sql.Null[string]
		var stageIndex, batchIndex sql.Null[int]
		if err := rows.Scan(&t.ID, &t.Name, &t.State, &t.Attempt, &t.WorkerID, &runID, &namespace, &pipeline, &stageIndex, &batchIndex); err != nil {
			return nil, fmt.Errorf("scan released task: %w", err)
		}
		t.RunID, t.Namespace, t.Pipeline = runID.V, namespace.V, pipeline.V
		if stageIndex.Valid {
			t.StageIndex = &stageIndex.V
		}
		if batchIndex.Valid {
			t.BatchIndex = &batchIndex.V
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// releaseOrphans releases tasks assigned to workers that no longer exist.
func (s *Store) releaseOrphans(ctx context.Context, tx *sql.Tx) ([]releasedTask, error) {
	released, err := releaseLost(ctx, tx, s.maxAttempts, s.now(), `
		SELECT id, worker_id, attempt FROM tasks
		WHERE state = 'assigned'
		  AND NOT EXISTS (SELECT 1 FROM workers w WHERE w.id = tasks.worker_id)
		FOR UPDATE`)
	if err != nil {
		return nil, fmt.Errorf("release orphans: %w", err)
	}
	return released, nil
}

// taskColumns are the columns scanTask reads, qualified so that they also work in UPDATE ... RETURNING.
const taskColumns = `tasks.id, tasks.name, tasks.state, tasks.attempt, tasks.priority, tasks.input, tasks.output, tasks.input_ref, tasks.output_ref, tasks.error_message,
	tasks.worker_id, tasks.created_at, tasks.assigned_at, tasks.finished_at, tasks.deadline, tasks.max_attempts,
	tasks.run_id, tasks.namespace, tasks.pipeline, tasks.stage_index, tasks.batch_index, tasks.batch_count,
	tasks.traceparent, tasks.tracestate`

// scanTask scans one row of taskColumns. It returns the row's scan error unwrapped.
func scanTask(row interface{ Scan(dest ...any) error }) (Task, error) {
	var t Task
	var input, output []byte
	var errorMessage, workerID, runID, namespace, pipeline, inputRef, outputRef, traceparent, tracestate sql.Null[string]
	var assignedAt, finishedAt, deadline sql.Null[time.Time]
	var stageIndex, batchIndex, batchCount sql.Null[int]
	err := row.Scan(&t.ID, &t.Name, &t.State, &t.Attempt, &t.Priority, &input, &output, &inputRef, &outputRef, &errorMessage, &workerID, &t.CreatedAt,
		&assignedAt, &finishedAt, &deadline, &t.MaxAttempts, &runID, &namespace, &pipeline, &stageIndex, &batchIndex, &batchCount,
		&traceparent, &tracestate)
	if err != nil {
		return Task{}, err
	}
	t.Input = input
	t.Output = output
	t.InputRef, t.OutputRef = inputRef.V, outputRef.V
	t.ErrorMessage = errorMessage.V
	t.WorkerID = workerID.V
	t.RunID, t.Namespace, t.Pipeline = runID.V, namespace.V, pipeline.V
	t.Traceparent, t.Tracestate = traceparent.V, tracestate.V
	if assignedAt.Valid {
		t.AssignedAt = &assignedAt.V
	}
	if finishedAt.Valid {
		t.FinishedAt = &finishedAt.V
	}
	if deadline.Valid {
		t.Deadline = &deadline.V
	}
	if stageIndex.Valid {
		t.StageIndex = &stageIndex.V
	}
	if batchIndex.Valid {
		t.BatchIndex = &batchIndex.V
	}
	if batchCount.Valid {
		t.BatchCount = &batchCount.V
	}
	return t, nil
}

// lockedTask is the part of an assigned task that settle decides on.
type lockedTask struct {
	ID         string
	Name       string
	Attempt    int
	AssignedAt time.Time
	Policy     Policy
	RunID      sql.Null[string]
	StageIndex sql.Null[int]

	// Where the task came from, for log lines.
	WorkerID   sql.Null[string]
	Namespace  sql.Null[string]
	Pipeline   sql.Null[string]
	BatchIndex sql.Null[int]

	// Trace context of the task's stage span; empty (NULL) for tasks without a trace.
	Traceparent sql.Null[string]
	Tracestate  sql.Null[string]

	// PausedUntil is when the pause of the task's stage queue ends, set by Complete for a pauseStage
	// result while the queue is paused. settle keeps the task queued until then.
	PausedUntil *time.Time
}

// transition is the new state of a task that leaves assigned.
type transition struct {
	State     string
	Attempt   int
	NotBefore *time.Time // set only when State is queued
	Output    json.RawMessage
	OutputRef string
	Message   string // stored as the task's error message
}

// settle decides what happens to the task t when the worker reports r at time now.
func settle(t lockedTask, r Result, now time.Time) transition {
	requeue := func(attempt int, delay time.Duration) transition {
		var notBefore *time.Time
		if delay > 0 {
			at := now.Add(delay)
			notBefore = &at
		}
		return transition{State: StateQueued, Attempt: attempt, NotBefore: notBefore, Message: r.ErrorMessage}
	}
	fail := transition{State: StateFailed, Attempt: t.Attempt, Message: r.ErrorMessage}

	switch {
	case r.State == StateSucceeded:
		return transition{State: StateSucceeded, Attempt: t.Attempt, Output: r.Output, OutputRef: r.OutputRef}
	case r.State == StateFailed && r.NonRetryable:
		return fail
	case r.State == ResultRetry && (r.Uncounted || r.PauseStage):
		var delay time.Duration
		if r.RetryAfter != nil {
			delay = *r.RetryAfter
		}
		next := requeue(t.Attempt-1, delay)
		if r.PauseStage && t.PausedUntil != nil && (next.NotBefore == nil || t.PausedUntil.After(*next.NotBefore)) {
			next.NotBefore = t.PausedUntil
		}
		return next
	case t.Attempt >= t.Policy.MaxAttempts:
		return fail
	case r.State == ResultRetry && r.RetryAfter != nil:
		return requeue(t.Attempt, *r.RetryAfter)
	default:
		return requeue(t.Attempt, t.Policy.retryDelay(t.Attempt))
	}
}

// Complete records the worker's result. It returns ErrTaskNotAssigned unless the task is
// assigned to workerID. A failed result re-queues the task while its stage allows more attempts.
// A single-task worker is removed with its first accepted result.
func (s *Store) Complete(ctx context.Context, workerID, taskID string, r Result) error {
	var (
		settledTask lockedTask
		next        transition
		now         time.Time
		removed     []removedWorker
	)
	err := database.InTx(ctx, s.db, func(tx *sql.Tx) error {
		t, err := scanLockedTask(tx.QueryRowContext(ctx, `
			SELECT `+lockedTaskColumns+`
			FROM tasks
			WHERE id = $1 AND worker_id = $2 AND state = 'assigned'
			FOR UPDATE`, taskID, workerID))
		if errors.Is(err, sql.ErrNoRows) {
			return ErrTaskNotAssigned
		}
		if err != nil {
			return fmt.Errorf("lock task: %w", err)
		}
		now = s.now()
		settledTask = t
		switch {
		case r.State == ResultRetry && r.PauseStage:
			if t.PausedUntil, err = pauseQueue(ctx, tx, t, now); err != nil {
				return err
			}
		case r.State == StateSucceeded && t.Policy.PauseInitial > 0:
			if err := resetPauses(ctx, tx, t); err != nil {
				return err
			}
		}
		if next, err = s.settleTask(ctx, tx, t, r, now); err != nil {
			return err
		}
		removed, err = removeWorkers(ctx, tx, `DELETE FROM workers WHERE id = $1 AND lifecycle = 'single-task' RETURNING id, name, task_names, lifecycle`, workerID)
		if err != nil {
			return fmt.Errorf("remove single-task worker: %w", err)
		}
		return s.appendEvents(ctx, tx, settledEvents(t, next))
	})
	if errors.Is(err, ErrTaskNotAssigned) {
		return err
	}
	if err != nil {
		return fmt.Errorf("workers: complete: %w", err)
	}
	s.obs.settled(ctx, settledTask, r, next, now)
	for _, w := range removed {
		s.obs.deregistered(ctx, w, 0)
	}
	return nil
}

const lockedTaskColumns = `id, name, attempt, assigned_at, max_attempts, backoff_type, backoff_initial_ms, backoff_max_ms,
	max_parallel, pause_initial_ms, pause_max_ms, run_id, stage_index, worker_id, namespace, pipeline, batch_index,
	traceparent, tracestate`

// scanLockedTask scans one row of lockedTaskColumns.
func scanLockedTask(row interface{ Scan(dest ...any) error }) (lockedTask, error) {
	var t lockedTask
	var backoffType sql.Null[string]
	var backoffInitial, backoffMax sql.Null[int64]
	var maxParallel sql.Null[int]
	var pauseInitial, pauseMax sql.Null[int64]
	err := row.Scan(&t.ID, &t.Name, &t.Attempt, &t.AssignedAt, &t.Policy.MaxAttempts, &backoffType, &backoffInitial, &backoffMax,
		&maxParallel, &pauseInitial, &pauseMax, &t.RunID, &t.StageIndex, &t.WorkerID, &t.Namespace, &t.Pipeline, &t.BatchIndex, &t.Traceparent, &t.Tracestate)
	if err != nil {
		return lockedTask{}, err
	}
	t.Policy.BackoffType = backoffType.V
	t.Policy.BackoffInitial = time.Duration(backoffInitial.V) * time.Millisecond
	t.Policy.BackoffMax = time.Duration(backoffMax.V) * time.Millisecond
	t.Policy.MaxParallel = maxParallel.V
	t.Policy.PauseInitial = time.Duration(pauseInitial.V) * time.Millisecond
	t.Policy.PauseMax = time.Duration(pauseMax.V) * time.Millisecond
	return t, nil
}

// settleTask moves the locked, assigned task t out of assigned according to r and wakes whoever
// has to know: pollers when a task became claimable at once, the run engine when a task ended failed
// or finished its stage.
func (s *Store) settleTask(ctx context.Context, tx *sql.Tx, t lockedTask, r Result, now time.Time) (transition, error) {
	next := settle(t, r, now)
	if err := s.applyTransition(ctx, tx, t.ID, next, now); err != nil {
		return transition{}, err
	}
	if t.RunID.Valid && next.State != StateQueued {
		if err := notifyRun(ctx, tx, t.ID, t.RunID.V, t.StageIndex.V, next.State == StateFailed); err != nil {
			return transition{}, err
		}
	}
	// A task of a limited stage that leaves assigned frees a slot for a waiting poller.
	if (next.State == StateQueued && next.NotBefore == nil) || t.Policy.MaxParallel > 0 {
		return next, notify(ctx, tx)
	}
	return next, nil
}

// pauseLength is how long the queue's pause number count (0-based) lasts: min(initial * 2^count, max).
func pauseLength(p Policy, count int) time.Duration {
	d := p.PauseInitial
	for i := 0; i < count && d < p.PauseMax; i++ {
		d *= 2
	}
	return min(d, p.PauseMax)
}

// pauseQueue handles a pauseStage signal for the locked task t. It locks the task's stage queue row and,
// when the task's stage declares a pause and the queue is not paused, pauses the queue. It returns when the
// queue's pause ends, or nil when the queue is not paused.
func pauseQueue(ctx context.Context, tx *sql.Tx, t lockedTask, now time.Time) (*time.Time, error) {
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO stage_queues (namespace, pipeline, name) VALUES ($1, $2, $3) ON CONFLICT (namespace, pipeline, name) DO NOTHING`,
		t.Namespace.V, t.Pipeline.V, t.Name); err != nil {
		return nil, fmt.Errorf("create queue row: %w", err)
	}
	var pausedUntil sql.Null[time.Time]
	var count int
	err := tx.QueryRowContext(ctx, `
		SELECT paused_until, pause_count FROM stage_queues WHERE namespace = $1 AND pipeline = $2 AND name = $3 FOR UPDATE`,
		t.Namespace.V, t.Pipeline.V, t.Name).Scan(&pausedUntil, &count)
	if err != nil {
		return nil, fmt.Errorf("lock queue row: %w", err)
	}
	if pausedUntil.Valid && pausedUntil.V.After(now) {
		return &pausedUntil.V, nil
	}
	if t.Policy.PauseInitial <= 0 {
		return nil, nil
	}
	until := now.Add(pauseLength(t.Policy, count))
	_, err = tx.ExecContext(ctx, `
		UPDATE stage_queues SET paused_until = $4, pause_count = pause_count + 1 WHERE namespace = $1 AND pipeline = $2 AND name = $3`,
		t.Namespace.V, t.Pipeline.V, t.Name, until)
	if err != nil {
		return nil, fmt.Errorf("pause queue: %w", err)
	}
	return &until, nil
}

// resetPauses starts the next pause of the task's stage queue from the initial length again when the task,
// claimed after the latest pause ended, succeeded.
func resetPauses(ctx context.Context, tx *sql.Tx, t lockedTask) error {
	_, err := tx.ExecContext(ctx, `
		UPDATE stage_queues SET pause_count = 0
		WHERE namespace = $1 AND pipeline = $2 AND name = $3 AND pause_count > 0 AND (paused_until IS NULL OR paused_until <= $4)`,
		t.Namespace.V, t.Pipeline.V, t.Name, t.AssignedAt)
	if err != nil {
		return fmt.Errorf("reset pauses: %w", err)
	}
	return nil
}

// QueuePause is a stage queue that is paused until Until. A bare task's queue has an empty Namespace and Pipeline.
type QueuePause struct {
	Namespace, Pipeline, Name string
	Until                     time.Time
}

// ActivePauses returns the stage queues that are paused now, ordered by queue.
func (s *Store) ActivePauses(ctx context.Context) ([]QueuePause, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT namespace, pipeline, name, paused_until FROM stage_queues WHERE paused_until > $1 ORDER BY namespace, pipeline, name`, s.now())
	if err != nil {
		return nil, fmt.Errorf("workers: active pauses: %w", err)
	}
	defer rows.Close()
	var pauses []QueuePause
	for rows.Next() {
		var p QueuePause
		if err := rows.Scan(&p.Namespace, &p.Pipeline, &p.Name, &p.Until); err != nil {
			return nil, fmt.Errorf("workers: active pauses: scan: %w", err)
		}
		pauses = append(pauses, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("workers: active pauses: %w", err)
	}
	return pauses, nil
}

// timeoutResult is what an expired delivery is settled as.
var timeoutResult = Result{State: StateFailed, ErrorMessage: "timeout", timedOut: true}

// TimeOutTasks handles assigned tasks whose deadline has passed like a retryable failed result with
// message "timeout" and returns how many it handled. It takes at most 500 per call.
func (s *Store) TimeOutTasks(ctx context.Context) (int, error) {
	type timedOut struct {
		task lockedTask
		next transition
	}
	var settled []timedOut
	var now time.Time
	err := database.InTx(ctx, s.db, func(tx *sql.Tx) error {
		settled = settled[:0]
		now = s.now()
		rows, err := tx.QueryContext(ctx, `
			SELECT `+lockedTaskColumns+`
			FROM tasks
			WHERE state = 'assigned' AND deadline IS NOT NULL AND deadline <= $1
			ORDER BY deadline
			LIMIT 500
			FOR UPDATE SKIP LOCKED`, now)
		if err != nil {
			return fmt.Errorf("select expired: %w", err)
		}
		defer rows.Close()
		var due []lockedTask
		for rows.Next() {
			t, err := scanLockedTask(rows)
			if err != nil {
				return fmt.Errorf("select expired: scan: %w", err)
			}
			due = append(due, t)
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("select expired: %w", err)
		}

		var events []RunEvent
		for _, t := range due {
			next, err := s.settleTask(ctx, tx, t, timeoutResult, now)
			if err != nil {
				return err
			}
			settled = append(settled, timedOut{t, next})
			events = append(events, settledEvents(t, next)...)
		}
		return s.appendEvents(ctx, tx, events)
	})
	if err != nil {
		return 0, fmt.Errorf("workers: time out tasks: %w", err)
	}
	for _, st := range settled {
		s.obs.settled(ctx, st.task, timeoutResult, st.next, now)
	}
	return len(settled), nil
}

// applyTransition writes next to the task, which the caller holds locked and assigned.
func (s *Store) applyTransition(ctx context.Context, tx *sql.Tx, taskID string, next transition, now time.Time) error {
	var output, outputRef any
	if next.State == StateSucceeded {
		output = []byte(next.Output)
		if next.OutputRef != "" {
			output, outputRef = []byte("null"), next.OutputRef
		}
	}
	var message any
	if next.Message != "" {
		message = next.Message
	}
	_, err := tx.ExecContext(ctx, `
		UPDATE tasks SET
			state         = $2::text,
			attempt       = $3,
			not_before    = $4,
			output        = $5,
			output_ref    = $8,
			error_message = $6,
			worker_id     = CASE WHEN $2::text = 'queued' THEN NULL ELSE worker_id END,
			assigned_at   = CASE WHEN $2::text = 'queued' THEN NULL ELSE assigned_at END,
			deadline      = NULL,
			finished_at   = CASE WHEN $2::text = 'queued' THEN NULL ELSE $7::timestamptz END,
			updated_at    = $7
		WHERE id = $1`,
		taskID, next.State, next.Attempt, next.NotBefore, output, message, now, outputRef)
	if err != nil {
		return fmt.Errorf("update task: %w", err)
	}
	return nil
}

// Drain tells the worker to finish its assigned tasks and claim no more. It returns ErrWorkerNotFound for an
// unknown worker.
func (s *Store) Drain(ctx context.Context, workerID string) error {
	res, err := s.db.ExecContext(ctx, `UPDATE workers SET draining = true WHERE id = $1`, workerID)
	if err != nil {
		return fmt.Errorf("workers: drain: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("workers: drain: %w", err)
	}
	if n == 0 {
		return ErrWorkerNotFound
	}
	return nil
}

// Deregister removes the worker and puts its assigned tasks back in the queue. The release does not count:
// the deliveries are given back (attempt - 1), because a worker that leaves on purpose did not fail them.
// An unknown worker is not an error.
func (s *Store) Deregister(ctx context.Context, workerID string) error {
	var released []releasedTask
	var removed []removedWorker
	err := database.InTx(ctx, s.db, func(tx *sql.Tx) error {
		var err error
		released, err = queryReleased(ctx, tx, `
			WITH lost AS (
				SELECT id, worker_id, attempt FROM tasks WHERE state = 'assigned' AND worker_id = $1 FOR UPDATE
			)
			UPDATE tasks t SET state = 'queued', attempt = GREATEST(t.attempt - 1, 0), worker_id = NULL, assigned_at = NULL,
				deadline = NULL, updated_at = $2
			FROM lost WHERE t.id = lost.id
			RETURNING `+releasedColumns, workerID, s.now())
		if err != nil {
			return fmt.Errorf("release tasks: %w", err)
		}
		if removed, err = removeWorkers(ctx, tx, `DELETE FROM workers WHERE id = $1 RETURNING id, name, task_names, lifecycle`, workerID); err != nil {
			return fmt.Errorf("delete worker: %w", err)
		}
		if len(released) == 0 {
			return nil
		}
		if err := s.appendEvents(ctx, tx, releasedEvents(releaseDeregistered, released)); err != nil {
			return err
		}
		return notify(ctx, tx)
	})
	if err != nil {
		return fmt.Errorf("workers: deregister: %w", err)
	}
	s.obs.released(ctx, releaseDeregistered, released)
	for _, w := range removed {
		s.obs.deregistered(ctx, w, len(released))
	}
	return nil
}

// PruneTasks deletes up to limit tasks that were queued by POST /v1/tasks (they belong to no run), ended
// succeeded, failed or cancelled and finished before cutoff, oldest first, and returns how many it deleted.
func (s *Store) PruneTasks(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	res, err := s.db.ExecContext(ctx, `
		DELETE FROM tasks WHERE id IN (
			SELECT id FROM tasks
			WHERE run_id IS NULL AND state IN ('succeeded', 'failed', 'cancelled') AND finished_at < $1
			ORDER BY finished_at
			LIMIT $2)`, cutoff, limit)
	if err != nil {
		return 0, fmt.Errorf("workers: prune tasks: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("workers: prune tasks: %w", err)
	}
	return n, nil
}

// ExpireWorkers removes workers silent for longer than timeout, releases their tasks and
// returns how many workers were removed.
func (s *Store) ExpireWorkers(ctx context.Context, timeout time.Duration) (int64, error) {
	var removed []removedWorker
	var released []releasedTask
	err := database.InTx(ctx, s.db, func(tx *sql.Tx) error {
		var err error
		removed, err = removeWorkers(ctx, tx,
			`DELETE FROM workers WHERE last_seen_at < $2::timestamptz - make_interval(secs => $1) RETURNING id, name, task_names, lifecycle`, timeout.Seconds(), s.now())
		if err != nil {
			return fmt.Errorf("delete workers: %w", err)
		}
		if len(removed) == 0 {
			return nil
		}
		released, err = s.releaseOrphans(ctx, tx)
		if err != nil || len(released) == 0 {
			return err
		}
		if err := s.appendEvents(ctx, tx, releasedEvents(releaseExpired, released)); err != nil {
			return err
		}
		return notify(ctx, tx)
	})
	if err != nil {
		return 0, fmt.Errorf("workers: expire: %w", err)
	}
	s.obs.released(ctx, releaseExpired, released)
	for _, w := range removed {
		s.obs.expired(ctx, w)
	}
	return int64(len(removed)), nil
}

// ListWorkers returns the workers matching f ordered by registration time.
func (s *Store) ListWorkers(ctx context.Context, f WorkerFilter) ([]Worker, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT w.id, w.name, w.task_names, w.capacity, w.lifecycle, w.draining, w.protocol_version, w.scope_namespace, w.scope_pipeline,
			w.last_seen_at, w.created_at, w.active
		FROM (
			SELECT w.id, w.name, w.task_names, w.capacity, w.lifecycle, w.draining, w.protocol_version, w.scope_namespace, w.scope_pipeline,
				w.last_seen_at, w.created_at,
				(SELECT count(*) FROM tasks t WHERE t.worker_id = w.id AND t.state = 'assigned') AS active
			FROM workers w
			WHERE ($1::text = '' OR w.task_names ? $1::text) AND ($2::text = '' OR w.lifecycle = $2::text)
				AND ($4::text = '' OR w.scope_namespace = $4::text)
		) w
		WHERE ($3::boolean IS NULL OR (NOT w.draining AND w.active < w.capacity) = $3::boolean)
		ORDER BY w.created_at, w.id`, f.TaskName, f.Lifecycle, f.Available, f.Namespace)
	if err != nil {
		return nil, fmt.Errorf("workers: list: %w", err)
	}
	defer rows.Close()

	var out []Worker
	for rows.Next() {
		var w Worker
		var names []byte
		var scopeNamespace, scopePipeline sql.Null[string]
		if err := rows.Scan(&w.ID, &w.Name, &names, &w.Capacity, &w.Lifecycle, &w.Draining, &w.ProtocolVersion, &scopeNamespace, &scopePipeline,
			&w.LastSeenAt, &w.RegisteredAt, &w.ActiveTasks); err != nil {
			return nil, fmt.Errorf("workers: list: scan: %w", err)
		}
		if err := json.Unmarshal(names, &w.TaskNames); err != nil {
			return nil, fmt.Errorf("workers: list: task names: %w", err)
		}
		if scopeNamespace.Valid {
			w.Scope = &Scope{Namespace: scopeNamespace.V, Pipeline: scopePipeline.V}
		}
		out = append(out, w)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("workers: list: %w", err)
	}
	return out, nil
}

// Enqueue queues a task and wakes pollers.
func (s *Store) Enqueue(ctx context.Context, name string, input json.RawMessage) (Task, error) {
	var t Task
	err := database.InTx(ctx, s.db, func(tx *sql.Tx) error {
		var err error
		t, err = scanTask(tx.QueryRowContext(ctx, `
			INSERT INTO tasks (name, input) VALUES ($1, $2)
			RETURNING `+taskColumns, name, []byte(input)))
		if err != nil {
			return fmt.Errorf("insert task: %w", err)
		}
		return notify(ctx, tx)
	})
	if err != nil {
		return Task{}, fmt.Errorf("workers: enqueue: %w", err)
	}
	s.obs.enqueued(name, 1)
	return t, nil
}

// GetTask returns the task, or ErrTaskNotFound.
func (s *Store) GetTask(ctx context.Context, id string) (Task, error) {
	t, err := scanTask(s.db.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM tasks WHERE id = $1`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return Task{}, ErrTaskNotFound
	}
	if err != nil {
		return Task{}, fmt.Errorf("workers: get task: %w", err)
	}
	return t, nil
}

// EnqueueStage queues one task per input of b (batch i gets b.Inputs[i]), each carrying b.Policy, and wakes pollers.
// Batches the stage already has are left alone.
func (s *Store) EnqueueStage(ctx context.Context, b StageBatch) error {
	type batchInput struct {
		Input json.RawMessage `json:"input"`
		Ref   string          `json:"ref"`
	}
	inputs := make([]batchInput, len(b.Inputs))
	for i, in := range b.Inputs {
		inputs[i] = batchInput{Input: in.Inline, Ref: in.Ref}
		if in.Ref != "" || len(in.Inline) == 0 {
			inputs[i].Input = json.RawMessage("null")
		}
	}
	batches, err := json.Marshal(inputs)
	if err != nil {
		return fmt.Errorf("workers: enqueue stage: %w", err)
	}
	var inserted int64
	err = database.InTx(ctx, s.db, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `
			INSERT INTO tasks (name, input, run_id, stage_index, batch_index,
				max_attempts, backoff_type, backoff_initial_ms, backoff_max_ms, timeout_ms,
				namespace, pipeline, batch_count, max_parallel, priority,
				rate_limit_max, rate_limit_period_ms, pause_initial_ms, pause_max_ms, input_ref, traceparent, tracestate)
			SELECT $1, e.item->'input', $2::uuid, $3::integer, (e.ordinality - 1)::integer,
				GREATEST($5::integer, 1), NULLIF($6::text, ''), NULLIF($7::bigint, 0), NULLIF($8::bigint, 0), NULLIF($9::bigint, 0),
				$10::text, $11::text, $12::integer, NULLIF($13::integer, 0), $18::integer,
				NULLIF($14::integer, 0), NULLIF($15::bigint, 0), NULLIF($16::bigint, 0), NULLIF($17::bigint, 0),
				NULLIF(e.item->>'ref', ''), NULLIF($19::text, ''), NULLIF($20::text, '')
			FROM jsonb_array_elements($4::jsonb) WITH ORDINALITY AS e(item, ordinality)
			ON CONFLICT (run_id, stage_index, batch_index) DO NOTHING`,
			b.Name, b.RunID, b.StageIndex, batches,
			b.Policy.MaxAttempts, b.Policy.BackoffType,
			b.Policy.BackoffInitial.Milliseconds(), b.Policy.BackoffMax.Milliseconds(), b.Policy.Timeout.Milliseconds(),
			b.Namespace, b.Pipeline, len(b.Inputs), b.Policy.MaxParallel,
			b.Policy.RateMax, b.Policy.RatePeriod.Milliseconds(), b.Policy.PauseInitial.Milliseconds(), b.Policy.PauseMax.Milliseconds(), b.Priority,
			b.Traceparent, b.Tracestate)
		if err != nil {
			return fmt.Errorf("insert tasks: %w", err)
		}
		if inserted, err = res.RowsAffected(); err != nil {
			return fmt.Errorf("rows affected: %w", err)
		}
		if inserted == 0 {
			return nil
		}
		event := RunEvent{RunID: b.RunID, Type: eventStageQueued, Detail: map[string]any{"stage": b.Name, "stage_index": b.StageIndex, "tasks": inserted}}
		if err := s.appendEvents(ctx, tx, []RunEvent{event}); err != nil {
			return err
		}
		return notify(ctx, tx)
	})
	if err != nil {
		return fmt.Errorf("workers: enqueue stage: %w", err)
	}
	s.obs.enqueued(b.Name, int(inserted))
	return nil
}

// cancelReturningNames runs a cancelling UPDATE that returns the name of each task it cancelled.
func (s *Store) cancelReturningNames(ctx context.Context, query string, args ...any) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("scan: %w", err)
		}
		names = append(names, name)
	}
	return names, rows.Err()
}

// CancelRunTasks cancels the queued and assigned tasks of run runID. Workers learn about their
// assigned tasks from the heartbeat response.
func (s *Store) CancelRunTasks(ctx context.Context, runID string) error {
	names, err := s.cancelReturningNames(ctx, `
		UPDATE tasks SET state = 'cancelled', finished_at = $2, deadline = NULL, updated_at = $2
		WHERE run_id = $1 AND state IN ('queued', 'assigned')
		RETURNING name`, runID, s.now())
	if err != nil {
		return fmt.Errorf("workers: cancel run tasks: %w", err)
	}
	s.obs.cancelled(names)
	return nil
}

// RequeueFailedStage puts the failed and cancelled tasks of stage stageIndex of run runID back in the queue
// with attempt 0, no worker, no result and no retry delay, and wakes pollers. It returns how many of them
// had failed (the others were cancelled). A non-empty stageTraceparent replaces the tasks' trace context:
// the retried run has a new run span, and with it a new stage span.
func (s *Store) RequeueFailedStage(ctx context.Context, runID string, stageIndex int, stageTraceparent string) (int, error) {
	var requeued, failed int
	err := database.InTx(ctx, s.db, func(tx *sql.Tx) error {
		err := tx.QueryRowContext(ctx, `
			WITH old AS (
				SELECT id, state FROM tasks
				WHERE run_id = $1 AND stage_index = $2 AND state IN ('failed', 'cancelled')
				FOR UPDATE
			), requeued AS (
				UPDATE tasks t SET state = 'queued', attempt = 0, worker_id = NULL, assigned_at = NULL, finished_at = NULL,
					deadline = NULL, not_before = NULL, error_message = NULL, output = NULL, output_ref = NULL, updated_at = $3,
					traceparent = COALESCE(NULLIF($4::text, ''), t.traceparent)
				FROM old WHERE t.id = old.id
				RETURNING t.id
			)
			SELECT (SELECT count(*) FROM requeued), (SELECT count(*) FROM old WHERE state = 'failed')`,
			runID, stageIndex, s.now(), stageTraceparent).Scan(&requeued, &failed)
		if err != nil {
			return fmt.Errorf("requeue: %w", err)
		}
		if requeued == 0 {
			return nil
		}
		return notify(ctx, tx)
	})
	if err != nil {
		return 0, fmt.Errorf("workers: requeue failed stage: %w", err)
	}
	return failed, nil
}

// CancelFinishedRunTasks cancels the queued and assigned tasks of runs that are failed or cancelled and
// returns how many it cancelled. It repairs runs whose synchronous cancellation did not happen.
func (s *Store) CancelFinishedRunTasks(ctx context.Context) (int64, error) {
	names, err := s.cancelReturningNames(ctx, `
		UPDATE tasks t SET state = 'cancelled', finished_at = $1, deadline = NULL, updated_at = $1
		FROM runs r
		WHERE t.run_id = r.id AND t.state IN ('queued', 'assigned') AND r.state IN ('failed', 'cancelled')
		RETURNING t.name`, s.now())
	if err != nil {
		return 0, fmt.Errorf("workers: cancel finished run tasks: %w", err)
	}
	s.obs.cancelled(names)
	return int64(len(names)), nil
}

// StageProgress counts the tasks of stage stageIndex of run runID by outcome.
func (s *Store) StageProgress(ctx context.Context, runID string, stageIndex int) (StageProgress, error) {
	var p StageProgress
	var queuedAt sql.Null[time.Time]
	err := s.db.QueryRowContext(ctx, `
		SELECT count(*),
			count(*) FILTER (WHERE state = 'succeeded'),
			count(*) FILTER (WHERE state = 'failed'),
			count(*) FILTER (WHERE state = 'cancelled'),
			COALESCE((SELECT f.error_message FROM tasks f
				WHERE f.run_id = $1 AND f.stage_index = $2 AND f.state = 'failed'
				ORDER BY f.batch_index LIMIT 1), ''),
			min(created_at)
		FROM tasks
		WHERE run_id = $1 AND stage_index = $2`, runID, stageIndex).
		Scan(&p.Total, &p.Succeeded, &p.Failed, &p.Cancelled, &p.FirstError, &queuedAt)
	if err != nil {
		return StageProgress{}, fmt.Errorf("workers: stage progress: %w", err)
	}
	p.QueuedAt = queuedAt.V
	return p, nil
}

// StageTaskCounts returns how many tasks of the run are in each state, per stage; stages without tasks are absent.
func (s *Store) StageTaskCounts(ctx context.Context, runID string) ([]StageTaskCount, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT stage_index, state, count(*) FROM tasks WHERE run_id = $1
		GROUP BY stage_index, state ORDER BY stage_index, state`, runID)
	if err != nil {
		return nil, fmt.Errorf("workers: stage task counts: %w", err)
	}
	defer rows.Close()
	var counts []StageTaskCount
	for rows.Next() {
		var c StageTaskCount
		if err := rows.Scan(&c.StageIndex, &c.State, &c.Count); err != nil {
			return nil, fmt.Errorf("workers: stage task counts: %w", err)
		}
		counts = append(counts, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("workers: stage task counts: %w", err)
	}
	return counts, nil
}

// ListRunTasks returns the tasks of the run matching f in (stage, batch) order, at most f.Limit; more reports
// that later matches exist. It never reads payloads.
func (s *Store) ListRunTasks(ctx context.Context, runID string, f RunTaskFilter) (tasks []RunTask, more bool, err error) {
	args := []any{runID}
	placeholder := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	query := `
		SELECT id, name, state, attempt, stage_index, batch_index, worker_id, assigned_at, finished_at, error_message
		FROM tasks WHERE run_id = $1`
	if f.StageIndex != nil {
		query += " AND stage_index = " + placeholder(*f.StageIndex)
	}
	if f.State != "" {
		query += " AND state = " + placeholder(f.State)
	}
	if f.After != nil {
		query += " AND (stage_index, batch_index) > (" + placeholder(f.After.StageIndex) + ", " + placeholder(f.After.BatchIndex) + ")"
	}
	query += " ORDER BY stage_index, batch_index LIMIT " + placeholder(f.Limit+1) //nolint:gosec // only constant fragments and placeholders are concatenated

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, false, fmt.Errorf("workers: list run tasks: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var t RunTask
		var workerID, errorMessage sql.Null[string]
		var assignedAt, finishedAt sql.Null[time.Time]
		if err := rows.Scan(&t.ID, &t.Name, &t.State, &t.Attempt, &t.StageIndex, &t.BatchIndex, &workerID, &assignedAt, &finishedAt, &errorMessage); err != nil {
			return nil, false, fmt.Errorf("workers: list run tasks: %w", err)
		}
		t.WorkerID, t.ErrorMessage = workerID.V, errorMessage.V
		if assignedAt.Valid {
			t.AssignedAt = &assignedAt.V
		}
		if finishedAt.Valid {
			t.FinishedAt = &finishedAt.V
		}
		tasks = append(tasks, t)
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("workers: list run tasks: %w", err)
	}
	if len(tasks) > f.Limit {
		tasks, more = tasks[:f.Limit], true
	}
	return tasks, more, nil
}

// StageOutputs returns the outputs of the succeeded tasks of stage stageIndex of run runID ordered by batch.
func (s *Store) StageOutputs(ctx context.Context, runID string, stageIndex int) ([]Payload, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT output, output_ref FROM tasks
		WHERE run_id = $1 AND stage_index = $2 AND state = 'succeeded'
		ORDER BY batch_index`, runID, stageIndex)
	if err != nil {
		return nil, fmt.Errorf("workers: stage outputs: %w", err)
	}
	defer rows.Close()

	var out []Payload
	for rows.Next() {
		var output []byte
		var ref sql.Null[string]
		if err := rows.Scan(&output, &ref); err != nil {
			return nil, fmt.Errorf("workers: stage outputs: scan: %w", err)
		}
		out = append(out, Payload{Inline: output, Ref: ref.V})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("workers: stage outputs: %w", err)
	}
	return out, nil
}

// RunPayloadRefs returns the distinct object keys of the inputs and outputs of the tasks of the runs.
func (s *Store) RunPayloadRefs(ctx context.Context, runIDs []string) ([]string, error) {
	ids, err := json.Marshal(runIDs)
	if err != nil {
		return nil, fmt.Errorf("workers: run payload refs: %w", err)
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT DISTINCT ref FROM (
			SELECT input_ref AS ref FROM tasks WHERE run_id IN (SELECT jsonb_array_elements_text($1::jsonb)::uuid)
			UNION ALL
			SELECT output_ref FROM tasks WHERE run_id IN (SELECT jsonb_array_elements_text($1::jsonb)::uuid)
		) r WHERE ref IS NOT NULL`, ids)
	if err != nil {
		return nil, fmt.Errorf("workers: run payload refs: %w", err)
	}
	defer rows.Close()
	var refs []string
	for rows.Next() {
		var ref string
		if err := rows.Scan(&ref); err != nil {
			return nil, fmt.Errorf("workers: run payload refs: scan: %w", err)
		}
		refs = append(refs, ref)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("workers: run payload refs: %w", err)
	}
	return refs, nil
}

// AssignedTask returns the task if it is assigned to the worker. It returns ErrTaskNotAssigned otherwise.
func (s *Store) AssignedTask(ctx context.Context, workerID, taskID string) (Task, error) {
	t, err := scanTask(s.db.QueryRowContext(ctx,
		`SELECT `+taskColumns+` FROM tasks WHERE id = $1 AND worker_id = $2 AND state = 'assigned'`, taskID, workerID))
	if errors.Is(err, sql.ErrNoRows) {
		return Task{}, ErrTaskNotAssigned
	}
	if err != nil {
		return Task{}, fmt.Errorf("workers: assigned task: %w", err)
	}
	return t, nil
}

// CountAvailableWorkers returns how many workers handle taskName for the pipeline, are not draining and have
// free capacity. A worker scoped to another pipeline does not count.
func (s *Store) CountAvailableWorkers(ctx context.Context, namespace, pipeline, taskName string) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `
		SELECT count(*) FROM workers w
		WHERE $1 IN (SELECT jsonb_array_elements_text(w.task_names))
		  AND (w.scope_namespace IS NULL OR (w.scope_namespace = $2 AND w.scope_pipeline = $3))
		  AND NOT w.draining
		  AND w.capacity > (SELECT count(*) FROM tasks t WHERE t.worker_id = w.id AND t.state = 'assigned')`,
		taskName, namespace, pipeline).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("workers: count available workers: %w", err)
	}
	return n, nil
}

// StageDemand is the open work of one stage of a pipeline: what its workers must scale to.
type StageDemand struct {
	Namespace, Pipeline, Name string
	Queued, Assigned          int
}

// StageDemand returns the queued and assigned tasks of every stage of a pipeline that has open tasks. Bare
// tasks belong to no stage and are not counted.
func (s *Store) StageDemand(ctx context.Context) ([]StageDemand, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT namespace, pipeline, name,
		       count(*) FILTER (WHERE state = 'queued'), count(*) FILTER (WHERE state = 'assigned')
		FROM tasks
		WHERE state IN ('queued', 'assigned') AND namespace IS NOT NULL
		GROUP BY namespace, pipeline, name`)
	if err != nil {
		return nil, fmt.Errorf("workers: stage demand: %w", err)
	}
	defer rows.Close()
	var out []StageDemand
	for rows.Next() {
		var d StageDemand
		if err := rows.Scan(&d.Namespace, &d.Pipeline, &d.Name, &d.Queued, &d.Assigned); err != nil {
			return nil, fmt.Errorf("workers: scan stage demand: %w", err)
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("workers: stage demand: %w", err)
	}
	return out, nil
}

// ActiveTasksByWorker returns the assigned tasks of each registered worker named in names. A name without a
// registered worker is absent.
func (s *Store) ActiveTasksByWorker(ctx context.Context, names []string) (map[string]int, error) {
	out := map[string]int{}
	if len(names) == 0 {
		return out, nil
	}
	list, err := json.Marshal(names)
	if err != nil {
		return nil, fmt.Errorf("workers: encode worker names: %w", err)
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT w.name, count(t.id)
		FROM workers w
		LEFT JOIN tasks t ON t.worker_id = w.id AND t.state = 'assigned'
		WHERE w.name IN (SELECT jsonb_array_elements_text($1::jsonb))
		GROUP BY w.name`, string(list))
	if err != nil {
		return nil, fmt.Errorf("workers: active tasks by worker: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var n int
		if err := rows.Scan(&name, &n); err != nil {
			return nil, fmt.Errorf("workers: scan active tasks: %w", err)
		}
		out[name] = n
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("workers: active tasks by worker: %w", err)
	}
	return out, nil
}

// QueueStat is what the queue gauges report about the open tasks of one task name.
type QueueStat struct {
	TaskName        string
	Queued          int
	Assigned        int
	OldestQueuedAge time.Duration // of the oldest queued task that is claimable now; 0 when none is
	Workers         int           // registered workers that serve the task name
	Capacity        int           // sum of their capacity
}

// QueueStats returns the open tasks per task name, ordered by name. Finished tasks are not counted: the
// counters cover them, and counting them would scan the whole table. A task name that only workers serve is
// listed with zero tasks. The oldest age counts only tasks that are claimable now, so it leaves out the tasks
// of suspended pipelines; they still count as queued. A non-empty namespace counts only the tasks of that
// namespace and the workers scoped to it: bare tasks and unscoped workers belong to no namespace.
func (s *Store) QueueStats(ctx context.Context, namespace string) ([]QueueStat, error) {
	now := s.now()
	rows, err := s.db.QueryContext(ctx, `
		WITH queued AS (
			SELECT t.name, count(*) AS queued,
				min(GREATEST(t.updated_at, COALESCE(t.not_before, t.updated_at)))
					FILTER (WHERE (t.not_before IS NULL OR t.not_before <= $1) AND NOT COALESCE((p.spec->>'suspend')::boolean, false)) AS oldest
			FROM tasks t LEFT JOIN pipelines p ON p.namespace = t.namespace AND p.name = t.pipeline
			WHERE t.state = 'queued' AND ($2::text = '' OR t.namespace = $2::text) GROUP BY t.name
		), assigned AS (
			SELECT name, count(*) AS assigned FROM tasks WHERE state = 'assigned' AND ($2::text = '' OR namespace = $2::text) GROUP BY name
		), fleet AS (
			SELECT n.name, count(*) AS workers, COALESCE(sum(w.capacity), 0) AS capacity
			FROM workers w CROSS JOIN LATERAL jsonb_array_elements_text(w.task_names) AS n(name)
			WHERE $2::text = '' OR w.scope_namespace = $2::text
			GROUP BY n.name
		)
		SELECT name, COALESCE(q.queued, 0), COALESCE(a.assigned, 0), q.oldest, COALESCE(f.workers, 0), COALESCE(f.capacity, 0)
		FROM queued q FULL JOIN assigned a USING (name) FULL JOIN fleet f USING (name)
		ORDER BY name COLLATE "C"`, now, namespace)
	if err != nil {
		return nil, fmt.Errorf("workers: queue stats: %w", err)
	}
	defer rows.Close()

	out := []QueueStat{}
	for rows.Next() {
		var st QueueStat
		var oldest sql.Null[time.Time]
		if err := rows.Scan(&st.TaskName, &st.Queued, &st.Assigned, &oldest, &st.Workers, &st.Capacity); err != nil {
			return nil, fmt.Errorf("workers: queue stats: scan: %w", err)
		}
		if oldest.Valid {
			st.OldestQueuedAge = max(now.Sub(oldest.V), 0)
		}
		out = append(out, st)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("workers: queue stats: %w", err)
	}
	return out, nil
}

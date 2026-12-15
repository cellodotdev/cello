package pipelines

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/cellodotdev/cello/api/v1alpha1"
	"github.com/cellodotdev/cello/internal/platform/database"
)

// Store persists pipelines in Postgres.
type Store struct {
	db  *sql.DB
	now func() time.Time // time of run deadlines
}

// NewStore returns a Store backed by db. now supplies the start time of run deadlines.
func NewStore(db *sql.DB, now func() time.Time) *Store {
	return &Store{db: db, now: now}
}

// Upsert inserts the pipeline or updates the existing row with the same namespace and name.
func (s *Store) Upsert(ctx context.Context, p Pipeline) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO pipelines (uid, namespace, name, generation, spec, next_run_at, accepted, accepted_reason, accepted_message)
		VALUES ($1, $2, $3, $4, $5, $6, $7 = 'True', $8, $9)
		ON CONFLICT (namespace, name) DO UPDATE SET
			uid = EXCLUDED.uid,
			generation = EXCLUDED.generation,
			spec = EXCLUDED.spec,
			accepted = EXCLUDED.accepted,
			accepted_reason = EXCLUDED.accepted_reason,
			accepted_message = EXCLUDED.accepted_message,
			-- The orchestrator reconciles every pipeline again at startup; an unchanged schedule must keep its pending tick.
			-- A pipeline that is now suspended has no tick (EXCLUDED is NULL), so resuming starts from the next cron time.
			next_run_at = CASE
				WHEN pipelines.next_run_at IS NOT NULL
				 AND EXCLUDED.next_run_at IS NOT NULL
				 AND pipelines.spec->>'schedule' IS NOT DISTINCT FROM EXCLUDED.spec->>'schedule'
				THEN pipelines.next_run_at ELSE EXCLUDED.next_run_at END,
			observed_at = now(),
			updated_at = now()`,
		p.UID, p.Namespace, p.Name, p.Generation, []byte(p.Spec), p.NextRunAt, p.Acceptance.Status, p.Acceptance.Reason, p.Acceptance.Message)
	if err != nil {
		return fmt.Errorf("pipelines: upsert: %w", err)
	}
	return nil
}

// Delete removes the pipeline. A row that is already gone is not an error.
func (s *Store) Delete(ctx context.Context, namespace, name string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM pipelines WHERE namespace = $1 AND name = $2`, namespace, name)
	if err != nil {
		return fmt.Errorf("pipelines: delete: %w", err)
	}
	return nil
}

// List returns the pipelines of the namespace ordered by namespace and name; an empty namespace lists all.
func (s *Store) List(ctx context.Context, namespace string) ([]Pipeline, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT uid, namespace, name, generation, spec, jsonb_array_length(spec->'stages'), observed_at
		FROM pipelines
		WHERE ($1 = '' OR namespace = $1)
		ORDER BY namespace, name`, namespace)
	if err != nil {
		return nil, fmt.Errorf("pipelines: list: %w", err)
	}
	defer rows.Close()

	var out []Pipeline
	for rows.Next() {
		var p Pipeline
		var spec []byte
		if err := rows.Scan(&p.UID, &p.Namespace, &p.Name, &p.Generation, &spec, &p.StageCount, &p.ObservedAt); err != nil {
			return nil, fmt.Errorf("pipelines: list: scan: %w", err)
		}
		p.Spec = spec
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pipelines: list: %w", err)
	}
	return out, nil
}

// GetPipeline returns the pipeline with its next run time and Accepted condition, or ErrPipelineNotFound.
func (s *Store) GetPipeline(ctx context.Context, namespace, name string) (Pipeline, error) {
	var p Pipeline
	var spec []byte
	var nextRunAt sql.Null[time.Time]
	var accepted sql.Null[bool]
	var reason, message sql.Null[string]
	err := s.db.QueryRowContext(ctx, `
		SELECT uid, namespace, name, generation, spec, jsonb_array_length(spec->'stages'), next_run_at, observed_at,
			accepted, accepted_reason, accepted_message
		FROM pipelines WHERE namespace = $1 AND name = $2`, namespace, name).
		Scan(&p.UID, &p.Namespace, &p.Name, &p.Generation, &spec, &p.StageCount, &nextRunAt, &p.ObservedAt, &accepted, &reason, &message)
	if errors.Is(err, sql.ErrNoRows) {
		return Pipeline{}, ErrPipelineNotFound
	}
	if err != nil {
		return Pipeline{}, fmt.Errorf("pipelines: get pipeline: %w", err)
	}
	p.Spec = spec
	if nextRunAt.Valid {
		p.NextRunAt = &nextRunAt.V
	}
	switch {
	case !accepted.Valid:
		p.Acceptance = Acceptance{Status: "Unknown", Reason: "NotReconciled", Message: "pipeline has not been reconciled since the orchestrator was upgraded"}
	case accepted.V:
		p.Acceptance = Acceptance{Status: "True", Reason: reason.V, Message: message.V}
	default:
		p.Acceptance = Acceptance{Status: "False", Reason: reason.V, Message: message.V}
	}
	return p, nil
}

// DuePipelines returns the pipelines whose next scheduled run is at or before now, earliest first.
func (s *Store) DuePipelines(ctx context.Context, now time.Time) ([]Pipeline, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, namespace, name, spec, next_run_at
		FROM pipelines
		WHERE next_run_at <= $1 AND NOT COALESCE((spec->>'suspend')::boolean, false)
		ORDER BY next_run_at, id`, now)
	if err != nil {
		return nil, fmt.Errorf("pipelines: due: %w", err)
	}
	defer rows.Close()

	var out []Pipeline
	for rows.Next() {
		var p Pipeline
		var spec []byte
		var nextRunAt time.Time
		if err := rows.Scan(&p.ID, &p.Namespace, &p.Name, &spec, &nextRunAt); err != nil {
			return nil, fmt.Errorf("pipelines: due: scan: %w", err)
		}
		p.Spec = spec
		p.NextRunAt = &nextRunAt
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pipelines: due: %w", err)
	}
	return out, nil
}

// StartRun consumes the schedule tick scheduledAt of the pipeline by moving its next tick to next and,
// unless a run is running and allowConcurrent is false, inserting a run that copies the pipeline's stages.
// taken is false when the pipeline's next tick is no longer scheduledAt (another replica took it, or the
// schedule changed). runID is empty when the tick was consumed without starting a run.
// A positive timeout sets the run's deadline that long from now. traceparent is the run span's trace context.
func (s *Store) StartRun(ctx context.Context, pipelineID string, scheduledAt, next time.Time, allowConcurrent bool, timeout time.Duration, traceparent string) (runID string, taken bool, err error) {
	var consumed int
	var started sql.Null[string]
	err = database.InTx(ctx, s.db, func(tx *sql.Tx) error {
		err := tx.QueryRowContext(ctx, `
		WITH due AS (
			UPDATE pipelines SET next_run_at = $3, updated_at = now()
			WHERE id = $1 AND next_run_at = $2::timestamptz
			RETURNING id, spec
		), started AS (
			INSERT INTO runs (pipeline_id, scheduled_at, stages, timeout_ms, deadline, traceparent)
			SELECT due.id, $2::timestamptz, due.spec->'stages', NULLIF($5::bigint, 0),
				CASE WHEN $5::bigint > 0 THEN $6::timestamptz + $5::bigint * interval '1 millisecond' END,
				NULLIF($7::text, '')
			FROM due
			WHERE $4::boolean OR NOT EXISTS (SELECT 1 FROM runs r WHERE r.pipeline_id = due.id AND r.state = 'running')
			ON CONFLICT (pipeline_id, scheduled_at) DO NOTHING
			RETURNING id
		)
		SELECT (SELECT count(*) FROM due), (SELECT id FROM started)`,
			pipelineID, scheduledAt, next, allowConcurrent, timeout.Milliseconds(), s.now(), traceparent).Scan(&consumed, &started)
		if err != nil || !started.Valid {
			return err
		}
		return s.AppendEvents(ctx, tx, s.now(), []Event{{RunID: started.V, Type: EventRunStarted,
			Detail: map[string]any{"trigger": TriggerSchedule, "scheduled_at": scheduledAt.UTC().Format(time.RFC3339Nano)}}})
	})
	if err != nil {
		return "", false, fmt.Errorf("pipelines: start run: %w", err)
	}
	return started.V, consumed > 0, nil
}

// RunningRuns returns the runs in state running, oldest first.
func (s *Store) RunningRuns(ctx context.Context) ([]Run, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT r.id, p.namespace, p.name, r.stages, r.stage_index, r.input, r.input_ref, r.priority, r.deadline,
			r.scheduled_at, r.started_at, r.traceparent, r.tracestate, r.trace_parent_span_id
		FROM runs r JOIN pipelines p ON p.id = r.pipeline_id
		WHERE r.state = 'running'
		ORDER BY r.started_at, r.id`)
	if err != nil {
		return nil, fmt.Errorf("pipelines: running runs: %w", err)
	}
	defer rows.Close()

	var out []Run
	for rows.Next() {
		run := Run{State: RunRunning}
		var stages, input []byte
		var deadline, scheduledAt sql.Null[time.Time]
		var inputRef, traceparent, tracestate, traceParentSpanID sql.Null[string]
		if err := rows.Scan(&run.ID, &run.Namespace, &run.Name, &stages, &run.StageIndex, &input, &inputRef, &run.Priority, &deadline,
			&scheduledAt, &run.StartedAt, &traceparent, &tracestate, &traceParentSpanID); err != nil {
			return nil, fmt.Errorf("pipelines: running runs: scan: %w", err)
		}
		run.Traceparent, run.Tracestate, run.TraceParentSpanID = traceparent.V, tracestate.V, traceParentSpanID.V
		if scheduledAt.Valid {
			run.ScheduledAt = &scheduledAt.V
		}
		run.Input = input
		run.InputRef = inputRef.V
		if deadline.Valid {
			run.Deadline = &deadline.V
		}
		if err := json.Unmarshal(stages, &run.Stages); err != nil {
			return nil, fmt.Errorf("pipelines: running runs: stages of run %s: %w", run.ID, err)
		}
		out = append(out, run)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pipelines: running runs: %w", err)
	}
	return out, nil
}

// PipelineStat is what the schedule and run gauges report about one pipeline.
type PipelineStat struct {
	Namespace       string
	Name            string
	NextRunAt       *time.Time // nil: no scheduled tick
	LastSuccessAt   *time.Time // nil: no run has succeeded
	Running         int        // runs in state running
	OldestRunningAt *time.Time // nil: no run is running
}

// PipelineStats returns one row per pipeline ordered by namespace and name.
func (s *Store) PipelineStats(ctx context.Context) ([]PipelineStat, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT p.namespace, p.name, p.next_run_at,
			(SELECT count(*) FROM runs r WHERE r.pipeline_id = p.id AND r.state = 'running'),
			(SELECT max(r.finished_at) FROM runs r WHERE r.pipeline_id = p.id AND r.state = 'succeeded'),
			(SELECT min(r.started_at) FROM runs r WHERE r.pipeline_id = p.id AND r.state = 'running')
		FROM pipelines p
		ORDER BY p.namespace, p.name`)
	if err != nil {
		return nil, fmt.Errorf("pipelines: pipeline stats: %w", err)
	}
	defer rows.Close()

	var out []PipelineStat
	for rows.Next() {
		var st PipelineStat
		var next, last, oldest sql.Null[time.Time]
		if err := rows.Scan(&st.Namespace, &st.Name, &next, &st.Running, &last, &oldest); err != nil {
			return nil, fmt.Errorf("pipelines: pipeline stats: scan: %w", err)
		}
		if next.Valid {
			st.NextRunAt = &next.V
		}
		if last.Valid {
			st.LastSuccessAt = &last.V
		}
		if oldest.Valid {
			st.OldestRunningAt = &oldest.V
		}
		out = append(out, st)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pipelines: pipeline stats: %w", err)
	}
	return out, nil
}

// AdvanceRun moves a running run from stage fromStage to the next one and adds failedTasks, the number of
// tasks of fromStage that failed, to the run's count. It does nothing if the run is elsewhere.
func (s *Store) AdvanceRun(ctx context.Context, runID string, fromStage, failedTasks int) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE runs SET stage_index = stage_index + 1, failed_tasks = failed_tasks + $3, updated_at = now()
		WHERE id = $1 AND stage_index = $2 AND state = 'running'`, runID, fromStage, failedTasks)
	if err != nil {
		return fmt.Errorf("pipelines: advance run: %w", err)
	}
	return nil
}

// FinishRun records the final state of a running run and adds failedTasks, the number of failed tasks of its
// last judged stage, to the run's count. It does nothing if the run already finished; finished tells
// whether this call changed the run.
func (s *Store) FinishRun(ctx context.Context, runID, state, errorMessage string, failedTasks int) (finished bool, err error) {
	err = database.InTx(ctx, s.db, func(tx *sql.Tx) error {
		var totalFailed int
		err := tx.QueryRowContext(ctx, `
			UPDATE runs SET state = $2, error_message = NULLIF($3, ''), failed_tasks = failed_tasks + $4,
				finished_at = now(), updated_at = now()
			WHERE id = $1 AND state = 'running'
			RETURNING failed_tasks`, runID, state, errorMessage, failedTasks).Scan(&totalFailed)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		finished = true
		detail := map[string]any{"state": state, "failed_tasks": totalFailed}
		if errorMessage != "" {
			detail["error"] = errorMessage
		}
		return s.AppendEvents(ctx, tx, s.now(), []Event{{RunID: runID, Type: EventRunFinished, Detail: detail}})
	})
	if err != nil {
		return false, fmt.Errorf("pipelines: finish run: %w", err)
	}
	return finished, nil
}

// CancelRun ends the run if it is running and returns it in its current state. cancelled tells whether
// this call ended it. It returns ErrRunNotFound for an unknown run.
func (s *Store) CancelRun(ctx context.Context, id string) (run Run, cancelled bool, err error) {
	err = database.InTx(ctx, s.db, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `
			UPDATE runs SET state = 'cancelled', finished_at = now(), updated_at = now()
			WHERE id = $1 AND state = 'running'`, id)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil || n == 0 {
			return err
		}
		cancelled = true
		return s.AppendEvents(ctx, tx, s.now(), []Event{{RunID: id, Type: EventRunFinished, Detail: map[string]any{"state": RunCancelled}}})
	})
	if err != nil {
		return Run{}, false, fmt.Errorf("pipelines: cancel run: %w", err)
	}
	run, err = s.GetRun(ctx, id)
	if err != nil {
		return Run{}, false, err
	}
	return run, cancelled, nil
}

// PrunableRun is a finished run the pruner may delete.
type PrunableRun struct {
	ID       string
	InputRef string // object key of the run's input when it was passed by reference
}

// PrunableRuns returns up to limit finished runs that should be deleted, oldest first. A
// pipeline's historyLimit for an outcome (succeeded; failed or cancelled) keeps that many of its newest runs
// of the outcome and deletes the rest, whatever their age. Runs of an outcome without a historyLimit are
// deleted once they finished before cutoff; a nil cutoff disables the age rule.
func (s *Store) PrunableRuns(ctx context.Context, cutoff *time.Time, limit int) ([]PrunableRun, error) {
	rows, err := s.db.QueryContext(ctx, `
		WITH limited AS (
			SELECT r.id, r.finished_at,
				row_number() OVER (PARTITION BY r.pipeline_id, r.state = 'succeeded' ORDER BY r.finished_at DESC, r.id DESC) AS rank,
				(CASE WHEN r.state = 'succeeded' THEN p.spec->'historyLimit'->>'succeeded'
				      ELSE p.spec->'historyLimit'->>'failed' END)::integer AS keep
			FROM runs r JOIN pipelines p ON p.id = r.pipeline_id
			WHERE r.state <> 'running' AND p.spec ? 'historyLimit'
		), by_count AS (
			SELECT id, finished_at FROM limited WHERE keep IS NOT NULL AND rank > keep
		), by_age AS (
			SELECT r.id, r.finished_at
			FROM runs r JOIN pipelines p ON p.id = r.pipeline_id
			WHERE $1::timestamptz IS NOT NULL AND r.state <> 'running' AND r.finished_at < $1
			  AND (CASE WHEN r.state = 'succeeded' THEN p.spec->'historyLimit'->>'succeeded'
			            ELSE p.spec->'historyLimit'->>'failed' END) IS NULL
			ORDER BY r.finished_at
			LIMIT $2
		)
		SELECT c.id, r.input_ref
		FROM (SELECT id, finished_at FROM by_count UNION SELECT id, finished_at FROM by_age) c
		JOIN runs r ON r.id = c.id
		ORDER BY c.finished_at, c.id
		LIMIT $2`, cutoff, limit)
	if err != nil {
		return nil, fmt.Errorf("pipelines: prunable runs: %w", err)
	}
	defer rows.Close()
	var runs []PrunableRun
	for rows.Next() {
		var run PrunableRun
		var inputRef sql.Null[string]
		if err := rows.Scan(&run.ID, &inputRef); err != nil {
			return nil, fmt.Errorf("pipelines: prunable runs: scan: %w", err)
		}
		run.InputRef = inputRef.V
		runs = append(runs, run)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pipelines: prunable runs: %w", err)
	}
	return runs, nil
}

// DeleteRuns deletes the finished runs with the given ids, with their tasks and idempotency keys, and
// returns how many it deleted. A run that is running is never deleted.
func (s *Store) DeleteRuns(ctx context.Context, ids []string) (int, error) {
	body, err := json.Marshal(ids)
	if err != nil {
		return 0, fmt.Errorf("pipelines: delete runs: %w", err)
	}
	res, err := s.db.ExecContext(ctx, `
		DELETE FROM runs WHERE state <> 'running' AND id IN (SELECT jsonb_array_elements_text($1::jsonb)::uuid)`, body)
	if err != nil {
		return 0, fmt.Errorf("pipelines: delete runs: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("pipelines: delete runs: %w", err)
	}
	return int(n), nil
}

// uniqueViolation is the Postgres error code of a unique constraint violation.
const uniqueViolation = "23505"

// RetryRun turns the failed run back into a running run: its error and finish time are cleared, requeuedFailed
// is subtracted from its failed task count (the failed tasks of the failed stage were re-queued) and its
// deadline starts over; a non-empty traceparent becomes the run span's new trace context. It returns ErrRunNotFound for an unknown run, ErrRunNotFailed for a run that is not
// failed and ErrConcurrencyKeyActive when another running run of the pipeline has the same concurrency key.
func (s *Store) RetryRun(ctx context.Context, id string, requeuedFailed int, traceparent string) (Run, error) {
	var retried bool
	err := database.InTx(ctx, s.db, func(tx *sql.Tx) error {
		var stageIndex int
		err := tx.QueryRowContext(ctx, `
		UPDATE runs SET state = 'running', error_message = NULL, finished_at = NULL,
			failed_tasks = GREATEST(failed_tasks - $2, 0),
			deadline = CASE WHEN timeout_ms IS NOT NULL THEN $3::timestamptz + timeout_ms * interval '1 millisecond' END,
			traceparent = COALESCE(NULLIF($4::text, ''), traceparent),
			updated_at = now()
		WHERE id = $1 AND state = 'failed'
		  AND NOT EXISTS (
			SELECT 1 FROM runs other
			WHERE other.pipeline_id = runs.pipeline_id AND other.concurrency_key = runs.concurrency_key
			  AND other.state = 'running' AND other.id <> runs.id)
		RETURNING stage_index`, id, requeuedFailed, s.now(), traceparent).Scan(&stageIndex)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		retried = true
		return s.AppendEvents(ctx, tx, s.now(), []Event{{RunID: id, Type: EventRunRetried, Detail: map[string]any{"stage_index": stageIndex}}})
	})
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == uniqueViolation {
		// Another run took the key between the check and the update.
		return Run{}, ErrConcurrencyKeyActive
	}
	if err != nil {
		return Run{}, fmt.Errorf("pipelines: retry run: %w", err)
	}
	run, err := s.GetRun(ctx, id)
	if err != nil {
		return Run{}, err
	}
	switch {
	case retried:
		return run, nil
	case run.State == RunFailed:
		return Run{}, ErrConcurrencyKeyActive
	default:
		return Run{}, ErrRunNotFailed
	}
}

const runSelect = `
	SELECT r.id, p.namespace, p.name, r.state, r.stages, r.stage_index, r.error_message, r.failed_tasks, r.priority,
		r.scheduled_at, r.started_at, r.finished_at, r.traceparent, r.tracestate, r.trace_parent_span_id
	FROM runs r JOIN pipelines p ON p.id = r.pipeline_id`

// scanRun scans one row of runSelect. It returns the row's scan error unwrapped.
func scanRun(row interface{ Scan(dest ...any) error }) (Run, error) {
	var run Run
	var stages []byte
	var errorMessage sql.Null[string]
	var scheduledAt, finishedAt sql.Null[time.Time]
	var traceparent, tracestate, traceParentSpanID sql.Null[string]
	err := row.Scan(&run.ID, &run.Namespace, &run.Name, &run.State, &stages, &run.StageIndex, &errorMessage, &run.FailedTasks, &run.Priority,
		&scheduledAt, &run.StartedAt, &finishedAt, &traceparent, &tracestate, &traceParentSpanID)
	if err != nil {
		return Run{}, err
	}
	run.Traceparent, run.Tracestate, run.TraceParentSpanID = traceparent.V, tracestate.V, traceParentSpanID.V
	if err := json.Unmarshal(stages, &run.Stages); err != nil {
		return Run{}, fmt.Errorf("stages of run %s: %w", run.ID, err)
	}
	run.ErrorMessage = errorMessage.V
	if scheduledAt.Valid {
		run.ScheduledAt = &scheduledAt.V
	}
	if finishedAt.Valid {
		run.FinishedAt = &finishedAt.V
	}
	return run, nil
}

// runListQuery builds the statement of ListRuns. Only constant fragments and numbered placeholders are
// concatenated, so each filter combination is its own plan and the cursor is an index condition.
func runListQuery(f RunFilter) (query string, args []any) {
	var conditions []string
	placeholder := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	switch {
	case f.Namespace != "" && f.Pipeline != "":
		// One pipeline: resolved once, so that its runs are read in index order without a sort.
		conditions = append(conditions, "r.pipeline_id = (SELECT id FROM pipelines WHERE namespace = "+placeholder(f.Namespace)+" AND name = "+placeholder(f.Pipeline)+")")
	case f.Namespace != "":
		conditions = append(conditions, "p.namespace = "+placeholder(f.Namespace))
	case f.Pipeline != "":
		conditions = append(conditions, "p.name = "+placeholder(f.Pipeline))
	}
	if f.State != "" {
		conditions = append(conditions, "r.state = "+placeholder(f.State))
	}
	if f.StartedAfter != nil {
		conditions = append(conditions, "r.started_at >= "+placeholder(*f.StartedAfter))
	}
	if f.StartedBefore != nil {
		conditions = append(conditions, "r.started_at < "+placeholder(*f.StartedBefore))
	}
	if f.Before != nil {
		conditions = append(conditions, "(r.started_at, r.id) < ("+placeholder(f.Before.StartedAt)+"::timestamptz, "+placeholder(f.Before.ID)+"::uuid)")
	}
	query = runSelect
	if len(conditions) > 0 {
		query += "\n\tWHERE " + strings.Join(conditions, " AND ")
	}
	query += "\n\tORDER BY r.started_at DESC, r.id DESC\n\tLIMIT " + placeholder(f.Limit+1)
	return query, args
}

// ListRuns returns the runs matching f, newest first, at most f.Limit; more reports that older matches exist.
func (s *Store) ListRuns(ctx context.Context, f RunFilter) (runs []Run, more bool, err error) {
	query, args := runListQuery(f)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, false, fmt.Errorf("pipelines: list runs: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		run, err := scanRun(rows)
		if err != nil {
			return nil, false, fmt.Errorf("pipelines: list runs: %w", err)
		}
		runs = append(runs, run)
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("pipelines: list runs: %w", err)
	}
	if len(runs) > f.Limit {
		runs, more = runs[:f.Limit], true
	}
	return runs, more, nil
}

// GetRun returns the run, or ErrRunNotFound.
func (s *Store) GetRun(ctx context.Context, id string) (Run, error) {
	run, err := scanRun(s.db.QueryRowContext(ctx, runSelect+" WHERE r.id = $1", id))
	if errors.Is(err, sql.ErrNoRows) {
		return Run{}, ErrRunNotFound
	}
	if err != nil {
		return Run{}, fmt.Errorf("pipelines: get run: %w", err)
	}
	return run, nil
}

// TriggerOptions are the caller's choices when starting a run on request.
type TriggerOptions struct {
	Input          json.RawMessage // input of the first stage's task; null when InputRef is set
	InputRef       string          // object key of an input the caller stored in object storage
	IdempotencyKey string          // a repeat with the same key returns the run it started
	ConcurrencyKey string          // while a run with this key is running, a trigger returns that run
	Priority       int             // -100 to 100; higher is claimed first

	// Trace context of the new run span; TraceParentSpanID is the caller's span id when the request
	// carried a valid traceparent.
	Traceparent       string
	Tracestate        string
	TraceParentSpanID string
}

// maxTriggerRounds bounds how often TriggerRun starts over after losing a race to a concurrent trigger.
const maxTriggerRounds = 3

// TriggerRun starts a run of the pipeline with o.Input as its first stage's input, regardless of the
// concurrency policy. A non-empty o.IdempotencyKey that already started a run of this pipeline returns
// that run with created false, also while the pipeline is suspended. A non-empty o.ConcurrencyKey
// that a running run of this pipeline has returns that run with created false. It returns
// ErrPipelineNotFound for an unknown pipeline and ErrPipelineSuspended for a new run of a suspended pipeline.
func (s *Store) TriggerRun(ctx context.Context, namespace, name string, o TriggerOptions) (run Run, created bool, err error) {
	var pipelineID string
	var specJSON []byte
	err = s.db.QueryRowContext(ctx, `SELECT id, spec FROM pipelines WHERE namespace = $1 AND name = $2`, namespace, name).
		Scan(&pipelineID, &specJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return Run{}, false, ErrPipelineNotFound
	}
	if err != nil {
		return Run{}, false, fmt.Errorf("pipelines: trigger run: %w", err)
	}
	var spec struct {
		Stages     json.RawMessage   `json:"stages"`
		RunTimeout v1alpha1.Duration `json:"runTimeout"`
		Suspend    bool              `json:"suspend"`
	}
	if err := json.Unmarshal(specJSON, &spec); err != nil {
		return Run{}, false, fmt.Errorf("pipelines: trigger run: decode spec: %w", err)
	}
	timeout, err := parseOptionalDuration(spec.RunTimeout)
	if err != nil {
		return Run{}, false, fmt.Errorf("pipelines: trigger run: runTimeout: %w", err)
	}

	for range maxTriggerRounds {
		// A repeat of a request that already started a run learns about its run, also while the pipeline is suspended.
		if o.IdempotencyKey != "" {
			if run, found, err := s.existingRun(ctx, `idempotency_key = $2`, pipelineID, o.IdempotencyKey); err != nil || found {
				return run, false, err
			}
		}
		if o.ConcurrencyKey != "" {
			if run, found, err := s.existingRun(ctx, `concurrency_key = $2 AND state = 'running'`, pipelineID, o.ConcurrencyKey); err != nil || found {
				return run, false, err
			}
		}
		if spec.Suspend {
			return Run{}, false, ErrPipelineSuspended
		}

		// No conflict target: the idempotency key and the concurrency key both make the insert a no-op.
		// Then a concurrent trigger won, and the next round returns its run.
		var runID string
		err = database.InTx(ctx, s.db, func(tx *sql.Tx) error {
			if err := tx.QueryRowContext(ctx, `
			INSERT INTO runs (pipeline_id, stages, input, idempotency_key, concurrency_key, timeout_ms, deadline, priority, input_ref,
				traceparent, tracestate, trace_parent_span_id)
			VALUES ($1, $2::jsonb, $3::jsonb, NULLIF($4::text, ''), NULLIF($5::text, ''), NULLIF($6::bigint, 0),
				CASE WHEN $6::bigint > 0 THEN $7::timestamptz + $6::bigint * interval '1 millisecond' END, $8::integer,
				NULLIF($9::text, ''), NULLIF($10::text, ''), NULLIF($11::text, ''), NULLIF($12::text, ''))
			ON CONFLICT DO NOTHING
			RETURNING id`,
				pipelineID, []byte(spec.Stages), []byte(o.Input), o.IdempotencyKey, o.ConcurrencyKey,
				timeout.Milliseconds(), s.now(), o.Priority, o.InputRef, o.Traceparent, o.Tracestate, o.TraceParentSpanID).Scan(&runID); err != nil {
				return err
			}
			return s.AppendEvents(ctx, tx, s.now(), []Event{{RunID: runID, Type: EventRunStarted, Detail: map[string]any{"trigger": TriggerAPI}}})
		})
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return Run{}, false, fmt.Errorf("pipelines: trigger run: %w", err)
		}
		run, err = s.GetRun(ctx, runID)
		if err != nil {
			return Run{}, false, fmt.Errorf("pipelines: trigger run: %w", err)
		}
		return run, true, nil
	}
	return Run{}, false, fmt.Errorf("pipelines: trigger run: lost %d races to concurrent triggers", maxTriggerRounds)
}

// existingRun returns the run of the pipeline matching condition, which refers to $2 as its only parameter
// besides the pipeline id.
func (s *Store) existingRun(ctx context.Context, condition, pipelineID, value string) (run Run, found bool, err error) {
	var runID string
	err = s.db.QueryRowContext(ctx, `SELECT id FROM runs WHERE pipeline_id = $1 AND `+condition, pipelineID, value).Scan(&runID)
	if errors.Is(err, sql.ErrNoRows) {
		return Run{}, false, nil
	}
	if err != nil {
		return Run{}, false, fmt.Errorf("pipelines: trigger run: existing run: %w", err)
	}
	run, err = s.GetRun(ctx, runID)
	if err != nil {
		return Run{}, false, fmt.Errorf("pipelines: trigger run: %w", err)
	}
	return run, true, nil
}

// parseOptionalDuration parses d; the empty duration is zero.
func parseOptionalDuration(d v1alpha1.Duration) (time.Duration, error) {
	if d == "" {
		return 0, nil
	}
	return d.Parse()
}

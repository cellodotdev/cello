package pipelines

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/cellodotdev/cello/internal/platform/database"
)

// Types of run events. The detail keys of each are listed in docs/observability.md. Details never contain
// task inputs, outputs or object keys.
const (
	EventRunStarted   = "run_started"
	EventStageQueued  = "stage_queued"
	EventTaskAssigned = "task_assigned"
	EventTaskReleased = "task_released"
	EventTaskRetried  = "task_retried"
	EventTaskFailed   = "task_failed"
	EventRunFinished  = "run_finished"
	EventRunRetried   = "run_retried"
)

// Event is an event to append to a run's history.
type Event struct {
	RunID  string
	Type   string
	Detail any // marshalled as the event's JSON detail; nil: {}
}

// StoredEvent is an event as read back.
type StoredEvent struct {
	Seq    int64
	Type   string
	At     time.Time
	Detail json.RawMessage
}

// runLockShared and runLockExclusive take the advisory lock that orders the events of run $1 (a UUID) for readers and writers.
// Writers take the shared lock before the INSERT that allocates a seq and hold it to the end of their
// transaction; the reader takes the exclusive lock before its SELECT. The reader therefore waits for every
// writer that already allocated a seq for the run, so a seq it has not seen is never committed later, while
// writers do not block each other.
const (
	runLockShared    = `SELECT pg_advisory_xact_lock_shared(hashtextextended($1::uuid::text, 0))`
	runLockExclusive = `SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text, 0))`
)

// AppendEvents appends events at time at in tx, in the order of the slice, which gives them ascending seq.
// The caller must append in one call, after the last statement of tx that can wait on a row lock: a writer
// that holds the shared lock while waiting for a row could deadlock with a reader queued for the exclusive
// lock.
func (s *Store) AppendEvents(ctx context.Context, tx *sql.Tx, at time.Time, events []Event) error {
	if len(events) == 0 {
		return nil
	}
	type row struct {
		RunID  string `json:"run_id"`
		Type   string `json:"type"`
		Detail any    `json:"detail"`
	}
	rows := make([]row, len(events))
	runIDs := make([]string, 0, len(events))
	for i, e := range events {
		rows[i] = row(e)
		if e.Detail == nil {
			rows[i].Detail = map[string]any{}
		}
		runIDs = append(runIDs, e.RunID)
	}
	// Ascending order, so that two writers that record events of several runs never wait for each other in a cycle.
	slices.Sort(runIDs)
	for _, id := range slices.Compact(runIDs) {
		if _, err := tx.ExecContext(ctx, runLockShared, id); err != nil {
			return fmt.Errorf("pipelines: append events: lock run: %w", err)
		}
	}
	body, err := json.Marshal(rows)
	if err != nil {
		return fmt.Errorf("pipelines: append events: %w", err)
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO run_events (run_id, type, at, detail)
		SELECT (e.item->>'run_id')::uuid, e.item->>'type', $2::timestamptz, e.item->'detail'
		FROM jsonb_array_elements($1::jsonb) WITH ORDINALITY AS e(item, position)
		ORDER BY e.position`, body, at)
	if err != nil {
		return fmt.Errorf("pipelines: append events: %w", err)
	}
	return nil
}

// ListEvents returns up to limit events of the run with seq greater than after, oldest first. more is true
// when there are further events. It returns ErrRunNotFound for an unknown run.
func (s *Store) ListEvents(ctx context.Context, runID string, after int64, limit int) (events []StoredEvent, more bool, err error) {
	err = database.InTx(ctx, s.db, func(tx *sql.Tx) error {
		var id string
		if err := tx.QueryRowContext(ctx, `SELECT id::text FROM runs WHERE id = $1`, runID).Scan(&id); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, runLockExclusive, id); err != nil {
			return fmt.Errorf("lock run: %w", err)
		}
		rows, err := tx.QueryContext(ctx, `
			SELECT seq, type, at, detail FROM run_events
			WHERE run_id = $1 AND seq > $2
			ORDER BY seq
			LIMIT $3`, id, after, limit+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var e StoredEvent
			var detail []byte
			if err := rows.Scan(&e.Seq, &e.Type, &e.At, &detail); err != nil {
				return fmt.Errorf("scan: %w", err)
			}
			e.Detail = detail
			events = append(events, e)
		}
		return rows.Err()
	})
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, ErrRunNotFound
	}
	if err != nil {
		return nil, false, fmt.Errorf("pipelines: list events: %w", err)
	}
	if len(events) > limit {
		events, more = events[:limit], true
	}
	return events, more, nil
}

// RecordEmptyStage appends a stage_queued event with no tasks for a stage that completed without any,
// unless the run already has one for the stage (the engine may see the same stage again).
func (s *Store) RecordEmptyStage(ctx context.Context, runID string, stageIndex int, stage string) error {
	err := database.InTx(ctx, s.db, func(tx *sql.Tx) error {
		var exists bool
		err := tx.QueryRowContext(ctx, `
			SELECT EXISTS (SELECT 1 FROM run_events
				WHERE run_id = $1 AND type = $2 AND (detail->>'stage_index')::integer = $3)`,
			runID, EventStageQueued, stageIndex).Scan(&exists)
		if err != nil || exists {
			return err
		}
		return s.AppendEvents(ctx, tx, s.now(), []Event{{RunID: runID, Type: EventStageQueued,
			Detail: map[string]any{"stage": stage, "stage_index": stageIndex, "tasks": 0}}})
	})
	if err != nil {
		return fmt.Errorf("pipelines: record empty stage: %w", err)
	}
	return nil
}

package workers

import (
	"context"
	"database/sql"
	"time"
)

// RunEvent is an event of a run's history, written by the queue in the transaction that changes a task.
// The types and detail keys are those of internal/pipelines (EventTaskAssigned and the like); internal/app
// adapts RunEvents to pipelines.Store.AppendEvents, so that this package does not import it.
type RunEvent struct {
	RunID  string
	Type   string
	Detail any
}

// RunEvents appends events to run histories inside tx. A call must come after the last statement of tx
// that can wait on a row lock.
type RunEvents interface {
	Append(ctx context.Context, tx *sql.Tx, at time.Time, events []RunEvent) error
}

// Event types the queue writes; they equal the constants of internal/pipelines.
const (
	eventStageQueued  = "stage_queued"
	eventTaskAssigned = "task_assigned"
	eventTaskReleased = "task_released"
	eventTaskRetried  = "task_retried"
	eventTaskFailed   = "task_failed"
)

// workerLostMessage is the error of a task that failed because its worker was lost.
const workerLostMessage = "worker lost"

// taskDetail is what every task event says about its task; extra are further key-value pairs. Details
// never contain the task's input, output or object keys.
func taskDetail(ref taskRef, extra ...any) map[string]any {
	d := map[string]any{"task_id": ref.ID, "stage": ref.Name, "attempt": ref.Attempt}
	if ref.StageIndex != nil {
		d["stage_index"] = *ref.StageIndex
	}
	if ref.BatchIndex != nil {
		d["batch_index"] = *ref.BatchIndex
	}
	for i := 0; i+1 < len(extra); i += 2 {
		d[extra[i].(string)] = extra[i+1]
	}
	return d
}

// assignedEvents are the task_assigned events of the run tasks among tasks.
func assignedEvents(tasks []Task) []RunEvent {
	var events []RunEvent
	for _, t := range tasks {
		if t.RunID != "" {
			events = append(events, RunEvent{RunID: t.RunID, Type: eventTaskAssigned, Detail: taskDetail(refOfTask(t), "worker_id", t.WorkerID)})
		}
	}
	return events
}

// releasedEvents are the events of run tasks taken from workers: task_released for each, and task_failed
// for each that became failed.
func releasedEvents(reason string, tasks []releasedTask) []RunEvent {
	var events []RunEvent
	for _, t := range tasks {
		if t.RunID == "" {
			continue
		}
		ref := refOfReleased(t)
		events = append(events, RunEvent{RunID: t.RunID, Type: eventTaskReleased, Detail: taskDetail(ref, "worker_id", t.WorkerID, "reason", reason, "state", t.State)})
		if t.State == StateFailed {
			events = append(events, RunEvent{RunID: t.RunID, Type: eventTaskFailed, Detail: taskDetail(ref, "error", workerLostMessage)})
		}
	}
	return events
}

// settledEvents is the event of a run task that left assigned through a worker's result or a timeout:
// task_retried when it goes back to the queue, task_failed when it ended failed, none when it succeeded.
func settledEvents(t lockedTask, next transition) []RunEvent {
	if !t.RunID.Valid {
		return nil
	}
	ref := refOfLocked(t)
	switch next.State {
	case StateQueued:
		extra := []any{"error", next.Message}
		if next.NotBefore != nil {
			extra = append(extra, "not_before", next.NotBefore.UTC().Format(time.RFC3339Nano))
		}
		return []RunEvent{{RunID: t.RunID.V, Type: eventTaskRetried, Detail: taskDetail(ref, extra...)}}
	case StateFailed:
		return []RunEvent{{RunID: t.RunID.V, Type: eventTaskFailed, Detail: taskDetail(ref, "error", next.Message)}}
	}
	return nil
}

// appendEvents writes events in tx; an empty slice writes nothing.
func (s *Store) appendEvents(ctx context.Context, tx *sql.Tx, events []RunEvent) error {
	if len(events) == 0 {
		return nil
	}
	return s.events.Append(ctx, tx, s.now(), events)
}

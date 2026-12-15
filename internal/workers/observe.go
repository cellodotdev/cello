package workers

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"github.com/cellodotdev/cello/internal/platform/logx"
	"github.com/cellodotdev/cello/internal/platform/tracing"
)

// SpanRecorder exports finished spans. *tracing.Recorder implements it.
type SpanRecorder interface {
	Record(ctx context.Context, s tracing.Span)
}

// deliverySpanID is the span id of one delivery of a task to a worker: unique per delivery, also for
// retries that do not count as an attempt, and the same on the poll and the result side because both read
// assigned_at back from the database.
func deliverySpanID(taskID string, assignedAt time.Time) string {
	return tracing.DeriveSpanID(taskID, strconv.FormatInt(assignedAt.UnixMicro(), 10))
}

// deliveryTraceparent is the trace context a worker continues from for this delivery of t; empty when
// the task has no trace context.
func deliveryTraceparent(t Task) string {
	if t.Traceparent == "" || t.AssignedAt == nil {
		return ""
	}
	return tracing.WithSpan(t.Traceparent, deliverySpanID(t.ID, *t.AssignedAt))
}

// Why tasks were released from a worker; the values of the `reason` label of cello_tasks_released_total.
const (
	releaseSessionLost  = "session_lost"
	releaseDeregistered = "deregistered"
	releaseExpired      = "expired"
)

// Observer receives what happened to workers and tasks after the transaction that did it committed: it
// counts it in Metrics and logs the lifecycle events to Log. The zero value does neither.
type Observer struct {
	Metrics *Metrics
	Log     *slog.Logger
	Spans   SpanRecorder // may be nil
}

func (o Observer) info(ctx context.Context, msg string, args ...any) {
	if o.Log != nil {
		o.Log.InfoContext(ctx, msg, args...)
	}
}

// releasedTask is a task a release statement took away from a worker.
type releasedTask struct {
	ID, Name, State                      string // State is the task's new state: queued or failed
	Attempt                              int
	WorkerID, RunID, Namespace, Pipeline string
	StageIndex, BatchIndex               *int
}

// taskRef is what a lifecycle log line says about a task, whichever statement produced it.
type taskRef struct {
	ID, Name, WorkerID         string
	Attempt                    int
	RunID, Namespace, Pipeline string // empty for a task that belongs to no run
	StageIndex, BatchIndex     *int
}

func refOfTask(t Task) taskRef {
	return taskRef{ID: t.ID, Name: t.Name, WorkerID: t.WorkerID, Attempt: t.Attempt,
		RunID: t.RunID, Namespace: t.Namespace, Pipeline: t.Pipeline, StageIndex: t.StageIndex, BatchIndex: t.BatchIndex}
}

func refOfLocked(t lockedTask) taskRef {
	ref := taskRef{ID: t.ID, Name: t.Name, WorkerID: t.WorkerID.V, Attempt: t.Attempt,
		RunID: t.RunID.V, Namespace: t.Namespace.V, Pipeline: t.Pipeline.V}
	if t.StageIndex.Valid {
		ref.StageIndex = &t.StageIndex.V
	}
	if t.BatchIndex.Valid {
		ref.BatchIndex = &t.BatchIndex.V
	}
	return ref
}

func refOfReleased(t releasedTask) taskRef {
	return taskRef{ID: t.ID, Name: t.Name, WorkerID: t.WorkerID, Attempt: t.Attempt,
		RunID: t.RunID, Namespace: t.Namespace, Pipeline: t.Pipeline, StageIndex: t.StageIndex, BatchIndex: t.BatchIndex}
}

// context adds the task's correlation fields to ctx. For a task of a run the stage is the task name.
func (t taskRef) context(ctx context.Context) context.Context {
	args := []any{logx.KeyTaskID, t.ID, logx.KeyTaskName, t.Name, logx.KeyWorkerID, t.WorkerID, logx.KeyAttempt, t.Attempt}
	if t.RunID != "" {
		args = append(args, logx.KeyRunID, t.RunID, logx.KeyNamespace, t.Namespace, logx.KeyPipeline, t.Pipeline, logx.KeyStage, t.Name)
	}
	return logx.With(ctx, args...)
}

// position is the part of a run task's place in its run that the correlation fields do not cover.
func (t taskRef) position() []any {
	var args []any
	if t.StageIndex != nil {
		args = append(args, "stage_index", *t.StageIndex)
	}
	if t.BatchIndex != nil {
		args = append(args, "batch_index", *t.BatchIndex)
	}
	return args
}

// registered records the new worker session id, once per task name it serves.
func (o Observer) registered(ctx context.Context, id string, r Registration) {
	for _, name := range r.TaskNames {
		o.Metrics.workerRegistered(name, r.Lifecycle)
	}
	o.info(logx.With(ctx, logx.KeyWorkerID, id), "worker registered",
		"worker_name", r.Name, "task_names", r.TaskNames, "capacity", r.Capacity, "lifecycle", r.Lifecycle)
}

// deregistered records a worker that left on purpose, once per task name it served; released is how
// many assigned tasks it gave back.
func (o Observer) deregistered(ctx context.Context, w removedWorker, released int) {
	for _, name := range w.TaskNames {
		o.Metrics.workerDeregistered(name, w.Lifecycle)
	}
	o.info(logx.With(ctx, logx.KeyWorkerID, w.ID), "worker deregistered", "released", released)
}

// expired records a worker removed for silence, once per task name it served.
func (o Observer) expired(ctx context.Context, w removedWorker) {
	for _, name := range w.TaskNames {
		o.Metrics.workerExpired(name, w.Lifecycle)
	}
	o.info(logx.With(ctx, logx.KeyWorkerID, w.ID), "worker expired", "worker_name", w.Name)
}

func (o Observer) enqueued(name string, n int) {
	o.Metrics.taskEnqueued(name, n)
}

// claimed records the tasks a claim assigned; waits[i] is how long tasks[i] waited.
func (o Observer) claimed(ctx context.Context, tasks []Task, waits []time.Duration) {
	for i, t := range tasks {
		o.Metrics.taskClaimed(t.Name, waits[i])
		ref := refOfTask(t)
		o.info(ref.context(ctx), "task claimed", ref.position()...)
	}
}

// settled records the worker's result r for t and the transition next it led to.
func (o Observer) settled(ctx context.Context, t lockedTask, r Result, next transition, now time.Time) {
	o.Metrics.taskExecuted(t.Name, now.Sub(t.AssignedAt))
	switch {
	case r.timedOut:
		o.Metrics.taskAttempt(t.Name, attemptTimeout)
	case r.State == StateSucceeded:
		o.Metrics.taskAttempt(t.Name, attemptSucceeded)
	case r.State == ResultRetry && (r.Uncounted || r.PauseStage):
		// The delivery is given back, not spent.
	default:
		o.Metrics.taskAttempt(t.Name, attemptHandlerFailure)
	}
	if next.State == StateSucceeded || next.State == StateFailed {
		o.Metrics.taskCompleted(t.Name, next.State)
	}

	ref := refOfLocked(t)
	args := append([]any{"status", r.State, "state", next.State, "duration_ms", now.Sub(t.AssignedAt).Milliseconds()}, ref.position()...)
	// The error message is worker text and may echo a payload: it stays out of the logs (ADR-0016).
	o.info(ref.context(ctx), "task reported", args...)
	o.recordDeliverySpan(ctx, t, r, next, now)
}

// recordDeliverySpan exports the span of the delivery that ended with result r. Deliveries that end by
// release or cancellation have no span: they are in the logs and the run's events.
func (o Observer) recordDeliverySpan(ctx context.Context, t lockedTask, r Result, next transition, now time.Time) {
	if o.Spans == nil || !t.Traceparent.Valid {
		return
	}
	s := tracing.Span{
		Name:         "task " + t.Name,
		Traceparent:  tracing.WithSpan(t.Traceparent.V, deliverySpanID(t.ID, t.AssignedAt)),
		Tracestate:   t.Tracestate.V,
		ParentSpanID: tracing.SpanID(t.Traceparent.V),
		Start:        t.AssignedAt,
		End:          now,
		Attributes: map[string]any{
			"cello.namespace":        t.Namespace.V,
			"cello.pipeline":         t.Pipeline.V,
			"cello.run.id":           t.RunID.V,
			"cello.stage.index":      t.StageIndex.V,
			"cello.task.id":          t.ID,
			"cello.task.name":        t.Name,
			"cello.task.attempt":     t.Attempt,
			"cello.task.batch_index": t.BatchIndex.V,
			"cello.worker.id":        t.WorkerID.V,
			"cello.task.state":       next.State,
		},
	}
	if r.State != StateSucceeded {
		s.Error = r.State // the message is worker text and stays out of spans (ADR-0016)
		if s.Error == "" {
			s.Error = r.State
		}
	}
	o.Spans.Record(ctx, s)
}

// released records tasks taken from workers: a delivery lost with its worker's session or expiry is a
// spent attempt, a deregistration gives the delivery back.
func (o Observer) released(ctx context.Context, reason string, tasks []releasedTask) {
	for _, t := range tasks {
		o.Metrics.taskReleased(t.Name, reason)
		if reason == releaseSessionLost || reason == releaseExpired {
			o.Metrics.taskAttempt(t.Name, attemptLostWorker)
		}
		if t.State == StateFailed {
			o.Metrics.taskCompleted(t.Name, StateFailed)
		}
		ref := refOfReleased(t)
		o.info(ref.context(ctx), "task released", append([]any{"reason", reason, "state", t.State}, ref.position()...)...)
	}
}

// cancelled records tasks that ended cancelled.
func (o Observer) cancelled(names []string) {
	for _, name := range names {
		o.Metrics.taskCompleted(name, StateCancelled)
	}
}

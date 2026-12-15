package pipelines

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/cellodotdev/cello/api/v1alpha1"
	"github.com/cellodotdev/cello/internal/platform/backoff"
	"github.com/cellodotdev/cello/internal/platform/database"
	"github.com/cellodotdev/cello/internal/platform/logx"
	"github.com/cellodotdev/cello/internal/platform/objectstore"
	"github.com/cellodotdev/cello/internal/platform/tracing"
)

// RunStore is the engine's view of schedules and runs. *Store implements it.
type RunStore interface {
	DuePipelines(ctx context.Context, now time.Time) ([]Pipeline, error)
	StartRun(ctx context.Context, pipelineID string, scheduledAt, next time.Time, allowConcurrent bool, timeout time.Duration, traceparent string) (runID string, taken bool, err error)
	RunningRuns(ctx context.Context) ([]Run, error)
	AdvanceRun(ctx context.Context, runID string, fromStage, failedTasks int) error
	FinishRun(ctx context.Context, runID, state, errorMessage string, failedTasks int) (finished bool, err error)
	// RecordEmptyStage records in the run's history that a stage completed without tasks.
	RecordEmptyStage(ctx context.Context, runID string, stageIndex int, stage string) error
}

// StageQueue queues and inspects the tasks of run stages.
type StageQueue interface {
	EnqueueStage(ctx context.Context, b StageBatch) error
	StageProgress(ctx context.Context, runID string, stageIndex int) (StageProgress, error)
	// CancelRunTasks cancels the queued and assigned tasks of the run.
	CancelRunTasks(ctx context.Context, runID string) error
	// StageOutputs returns the outputs of the succeeded tasks of the stage in batch order.
	StageOutputs(ctx context.Context, runID string, stageIndex int) ([]Payload, error)
	// CountAvailableWorkers counts the workers that serve the stage of the pipeline: not draining, with free
	// capacity, unscoped or scoped to this pipeline.
	CountAvailableWorkers(ctx context.Context, namespace, pipeline, taskName string) (int, error)
}

const (
	// outageBackoffMax caps the wait between passes while the database is unreachable.
	outageBackoffMax = 30 * time.Second
	outageJitter     = 0.2
)

// Engine starts runs of scheduled pipelines and drives all running runs stage by stage.
// It does not implement NeedLeaderElection, so once leader election is enabled it runs on the leader only.
type Engine struct {
	runs     RunStore
	queue    StageQueue
	interval time.Duration
	now      func() time.Time
	log      *slog.Logger
	wake     chan struct{}

	payloads    PayloadStore // nil: payloads are never passed by reference
	inlineLimit int64        // an input built by the engine larger than this goes to payloads
	metrics     *Metrics
	spans       SpanRecorder // nil: no spans

	// Outage state. Only the engine's goroutine touches it: Tick and everything it calls run sequentially.
	backoff  backoff.Policy
	failures int           // consecutive passes that met an unreachable database
	retryIn  time.Duration // wait before the next pass after a failed one
	passErr  error         // the first unreachable-database error of the current pass
}

// EngineConfig holds what NewEngine needs. Now supplies the current time. With Payloads the engine
// stores a task input larger than InlineLimit bytes in object storage and passes the key; without it
// every input stays inline. Metrics may be nil.
type EngineConfig struct {
	Runs        RunStore
	Queue       StageQueue
	Payloads    PayloadStore
	InlineLimit int64
	Interval    time.Duration
	Now         func() time.Time
	Metrics     *Metrics
	Spans       SpanRecorder // may be nil
	Log         *slog.Logger
}

// NewEngine returns an Engine that ticks every c.Interval.
func NewEngine(c EngineConfig) *Engine {
	return &Engine{
		runs: c.Runs, queue: c.Queue, payloads: c.Payloads, inlineLimit: c.InlineLimit,
		interval: c.Interval, now: c.Now, metrics: c.Metrics, spans: c.Spans, log: c.Log, wake: make(chan struct{}, 1),
		backoff: backoff.Policy{Base: c.Interval, Max: outageBackoffMax, Jitter: outageJitter},
	}
}

// Wake makes the engine run a pass now instead of at the next interval. It never blocks.
func (e *Engine) Wake() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

// Start runs a pass every interval and whenever Wake is called, until ctx is done. While the database is unreachable
// the wait between passes grows (see nextDelay); a wake still runs a pass at once, so that a reconnected listener
// recovers without waiting.
// It is a controller-runtime manager Runnable.
func (e *Engine) Start(ctx context.Context) error {
	timer := time.NewTimer(e.interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		case <-e.wake:
		}
		e.Tick(ctx)
		timer.Reset(e.nextDelay())
	}
}

// nextDelay is the wait after a pass: the interval, or the backoff while passes keep meeting an unreachable database.
func (e *Engine) nextDelay() time.Duration {
	if e.failures == 0 {
		return e.interval
	}
	return e.retryIn
}

// Tick starts due runs, then advances running runs. It logs errors and never returns them:
// every step is idempotent, so the next pass repeats whatever failed. A pass that meets an unreachable database
// stops at the first such error and logs one line for the whole pass (see settle).
func (e *Engine) Tick(ctx context.Context) {
	start := time.Now()
	e.passErr = nil
	e.startDueRuns(ctx)
	if e.passErr == nil {
		e.advanceRuns(ctx)
	}
	e.metrics.tickDone(time.Since(start), e.now())
	e.settle(ctx)
}

// settle ends a pass: it logs the recovery or the one error line of a failed pass and schedules the next one.
func (e *Engine) settle(ctx context.Context) {
	if e.passErr == nil {
		if e.failures > 0 {
			e.log.InfoContext(ctx, "engine recovered", "failures", e.failures)
		}
		e.failures = 0
		return
	}
	e.failures++
	e.retryIn = e.backoff.Delay(e.failures, rand.Float64)
	e.log.ErrorContext(ctx, "engine pass failed; backing off", "error", e.passErr, "failures", e.failures, "retry_in_seconds", e.retryIn.Seconds())
}

func (e *Engine) startDueRuns(ctx context.Context) {
	now := e.now()
	due, err := e.runs.DuePipelines(ctx, now)
	if err != nil {
		e.logError(ctx, "list due pipelines failed", err)
		return
	}
	for _, p := range due {
		pctx := logx.With(ctx, logx.KeyNamespace, p.Namespace, logx.KeyPipeline, p.Name)
		if err := e.startRun(pctx, p, now); err != nil {
			e.logError(pctx, "start run failed", err)
		}
		if e.passErr != nil {
			return
		}
	}
}

func (e *Engine) startRun(ctx context.Context, p Pipeline, now time.Time) error {
	var spec v1alpha1.PipelineSpec
	if err := json.Unmarshal(p.Spec, &spec); err != nil {
		return fmt.Errorf("pipelines: decode spec: %w", err)
	}
	next, err := nextRun(spec.Schedule, now)
	if err != nil {
		return err
	}
	timeout, err := parseOptionalDuration(spec.RunTimeout)
	if err != nil {
		return fmt.Errorf("pipelines: runTimeout: %w", err)
	}
	runID, taken, err := e.runs.StartRun(ctx, p.ID, *p.NextRunAt, next, spec.ConcurrencyPolicy == v1alpha1.AllowConcurrent, timeout, tracing.NewTraceparent())
	if err != nil {
		return err
	}
	switch {
	case !taken:
	case runID == "":
		e.metrics.tickSkipped(p.Namespace, p.Name)
		e.log.InfoContext(ctx, "scheduled run skipped: earlier run still running", "scheduled_at", *p.NextRunAt)
	default:
		e.metrics.runStarted(p.Namespace, p.Name, TriggerSchedule)
		e.metrics.scheduleStarted(p.Namespace, p.Name, now.Sub(*p.NextRunAt))
		e.log.InfoContext(logx.With(ctx, logx.KeyRunID, runID), "run started", "scheduled_at", *p.NextRunAt)
	}
	return nil
}

func (e *Engine) advanceRuns(ctx context.Context) {
	runs, err := e.runs.RunningRuns(ctx)
	if err != nil {
		e.logError(ctx, "list running runs failed", err)
		return
	}
	for _, run := range runs {
		rctx := logx.With(ctx, logx.KeyRunID, run.ID, logx.KeyNamespace, run.Namespace, logx.KeyPipeline, run.Name)
		if err := e.advanceRun(rctx, run); err != nil {
			e.logError(rctx, "advance run failed", err)
		}
		if e.passErr != nil {
			return
		}
	}
}

// advanceRun queues the current stage, or finishes the run, or moves to the next stage once the current one succeeded.
func (e *Engine) advanceRun(ctx context.Context, run Run) error {
	if run.Deadline != nil && !e.now().Before(*run.Deadline) {
		progress, err := e.queue.StageProgress(ctx, run.ID, run.StageIndex)
		if err != nil {
			return err
		}
		return e.finish(ctx, run, outcome{State: RunFailed, Message: "run timeout", Stage: run.StageIndex, Progress: progress})
	}
	for stage := run.StageIndex; stage < len(run.Stages); stage++ {
		progress, err := e.queue.StageProgress(ctx, run.ID, stage)
		if err != nil {
			return err
		}
		if progress.Total == 0 {
			finished, err := e.queueStage(ctx, run, stage)
			if err != nil || !finished {
				return err
			}
			// The stage has no tasks and is complete: continue with the next stage in this pass.
		} else {
			done, failure, reason := judge(run.Stages[stage], progress)
			if failure != "" {
				name := run.Stages[stage].Name
				return e.finish(ctx, run, outcome{
					State: RunFailed, Message: fmt.Sprintf("stage %s: %s", name, failure), Reason: fmt.Sprintf("stage %s: %s", name, reason),
					FailedTasks: progress.Failed, Stage: stage, Progress: progress,
				})
			}
			if !done {
				return nil
			}
		}
		if stage == len(run.Stages)-1 {
			return e.finish(ctx, run, outcome{State: RunSucceeded, FailedTasks: progress.Failed, Stage: stage, Progress: progress})
		}
		if err := e.runs.AdvanceRun(ctx, run.ID, stage, progress.Failed); err != nil {
			return err
		}
		recordStageSpan(ctx, e.spans, run, stage, progress, "", e.now())
	}
	return nil
}

// judge decides from the progress of a stage's tasks whether the stage is complete (done) or has
// failed the run (failure is the reason). Neither means the stage is still running. reason is failure
// without worker text: it equals failure except where failure is the error a worker reported.
func judge(stage v1alpha1.Stage, p StageProgress) (done bool, failure, reason string) {
	switch {
	case p.Cancelled > 0:
		return false, "task cancelled", "task cancelled"
	case stage.FailurePolicy != v1alpha1.FailContinue:
		if p.Failed > 0 {
			return false, p.FirstError, "a task failed"
		}
		return p.Succeeded == p.Total, "", ""
	case p.Succeeded+p.Failed < p.Total:
		return false, "", ""
	}
	limit := 100
	if stage.MaxFailedPercent != nil {
		limit = int(*stage.MaxFailedPercent)
	}
	// Exact arithmetic: integer division would let 1 of 3 pass a 33% limit.
	if p.Failed*100 > limit*p.Total {
		failure = fmt.Sprintf("%d of %d tasks failed (limit %d%%)", p.Failed, p.Total, limit)
		return false, failure, failure
	}
	return true, "", ""
}

// queueStage queues the tasks of the stage. finished is true when the stage has no tasks to run and is
// therefore complete (a fan-out stage whose input has no items); it is false when tasks were queued and
// when the run was failed instead.
func (e *Engine) queueStage(ctx context.Context, run Run, stage int) (finished bool, err error) {
	inputs, problem, err := e.stageInputs(ctx, run, stage)
	if err != nil {
		return false, err
	}
	if problem != "" {
		return false, e.finish(ctx, run, outcome{State: RunFailed, Message: problem, Stage: stage})
	}
	policy, err := policyOf(run.Stages[stage])
	if err != nil {
		return false, e.finish(ctx, run, outcome{State: RunFailed, Message: fmt.Sprintf("stage %s: %s", run.Stages[stage].Name, err), Stage: stage})
	}
	if len(inputs) > 0 {
		batch := StageBatch{RunID: run.ID, StageIndex: stage, TaskName: run.Stages[stage].Name, Namespace: run.Namespace, Pipeline: run.Name, Priority: run.Priority, Policy: policy, Inputs: inputs,
			Traceparent: stageTraceparent(run.Traceparent, stage), Tracestate: run.Tracestate}
		if err := e.queue.EnqueueStage(ctx, batch); err != nil {
			return false, err
		}
	} else if err := e.runs.RecordEmptyStage(ctx, run.ID, stage, run.Stages[stage].Name); err != nil {
		return false, err
	}
	e.log.InfoContext(ctx, "stage queued", logx.KeyStage, run.Stages[stage].Name, "tasks", len(inputs))
	return len(inputs) == 0, nil
}

// outcome is how a run ended: its final state and message, the stage it ended in and what is known of that
// stage's tasks (zero Progress when the stage has none), and the failed tasks to add to the run's count.
type outcome struct {
	State       string
	Message     string // stored with the run and shown by the API; may carry worker text
	Reason      string // what logs and spans carry instead of Message; never worker text; empty: Message
	FailedTasks int
	Stage       int
	Progress    StageProgress
}

func (e *Engine) finish(ctx context.Context, run Run, o outcome) error {
	state, message := o.State, o.Message
	reason := cmp.Or(o.Reason, message)
	finished, err := e.runs.FinishRun(ctx, run.ID, state, message, o.FailedTasks)
	if err != nil {
		return err
	}
	if !finished {
		// The run already ended, for example cancelled through the API; whoever ended it did the follow-up.
		return nil
	}
	if state == RunFailed {
		// The reaper's sweep repeats this for a run whose tasks could not be cancelled now.
		if err := e.queue.CancelRunTasks(ctx, run.ID); err != nil {
			e.logError(ctx, "cancel tasks of failed run failed", err)
		}
	}
	var attrs []any
	if reason != "" {
		attrs = append(attrs, "error", reason)
	}
	end := e.now()
	e.metrics.runFinished(run, state, end)
	stageFailure := ""
	if state == RunFailed {
		stageFailure = reason
	}
	recordStageSpan(ctx, e.spans, run, o.Stage, o.Progress, stageFailure, end)
	recordRunSpan(ctx, e.spans, run, state, reason, end)
	e.log.InfoContext(ctx, "run "+state, attrs...)
	return nil
}

// stageInputs returns the input of each task of the stage. A non-empty problem fails the run;
// err means the engine could not tell and retries on the next tick.
func (e *Engine) stageInputs(ctx context.Context, run Run, stage int) (inputs []Payload, problem string, err error) {
	if stage == 0 {
		return []Payload{{Inline: run.Input, Ref: run.InputRef}}, "", nil
	}
	prev, err := e.queue.StageOutputs(ctx, run.ID, stage-1)
	if err != nil {
		return nil, "", err
	}

	current, previous := run.Stages[stage], run.Stages[stage-1]
	missing := fmt.Sprintf("stage %s: a payload of stage %s is missing from object storage", current.Name, previous.Name)
	switch current.FanOut {
	case v1alpha1.FanOutPerItem:
		items, problem, err := e.previousItems(ctx, prev, current, previous)
		if err != nil {
			problem, err := payloadProblem(err, missing)
			return nil, problem, err
		}
		if problem != "" {
			return nil, problem, nil
		}
		size := 1
		if current.BatchSize != nil {
			size = int(*current.BatchSize)
		}
		inputs, err := e.store(ctx, run, stage, chunk(items, size))
		return inputs, "", err
	case v1alpha1.FanOutPerAvailableWorker:
		items, problem, err := e.previousItems(ctx, prev, current, previous)
		if err != nil {
			problem, err := payloadProblem(err, missing)
			return nil, problem, err
		}
		if problem != "" {
			return nil, problem, nil
		}
		workers, err := e.fanOutWorkers(ctx, run, current)
		if err != nil {
			return nil, "", err
		}
		inputs, err := e.store(ctx, run, stage, splitBatches(items, workers))
		return inputs, "", err
	}

	if previous.FanOut == "" {
		if len(prev) == 0 {
			return nil, "", fmt.Errorf("pipelines: stage %s has no output of stage %s", current.Name, previous.Name)
		}
		// Passed through unchanged, a reference without reading the object.
		return []Payload{prev[0]}, "", nil
	}
	outputs := make([]json.RawMessage, len(prev))
	for i, p := range prev {
		if outputs[i], err = e.resolve(ctx, p); err != nil {
			problem, err := payloadProblem(err, missing)
			return nil, problem, err
		}
	}
	fanIn, err := json.Marshal(outputs)
	if err != nil {
		return nil, "", fmt.Errorf("pipelines: marshal fan-in input: %w", err)
	}
	inputs, err = e.store(ctx, run, stage, []json.RawMessage{fanIn})
	return inputs, "", err
}

// payloadProblem separates a missing object, which fails the run with the problem, from any other
// error, which the engine retries on the next tick.
func payloadProblem(err error, missing string) (problem string, retry error) {
	if errors.Is(err, objectstore.ErrNotFound) {
		return missing, nil
	}
	return "", err
}

// resolve returns the JSON of the payload, reading the object when it is passed by reference.
func (e *Engine) resolve(ctx context.Context, p Payload) (json.RawMessage, error) {
	if p.Ref == "" {
		return p.Inline, nil
	}
	if e.payloads == nil {
		return nil, fmt.Errorf("pipelines: payload %s is passed by reference but object storage is not configured", p.Ref)
	}
	body, _, err := e.payloads.Get(ctx, p.Ref)
	if err != nil {
		return nil, fmt.Errorf("pipelines: read payload %s: %w", p.Ref, err)
	}
	defer body.Close()
	raw, err := io.ReadAll(body)
	if err != nil {
		return nil, fmt.Errorf("pipelines: read payload %s: %w", p.Ref, err)
	}
	return raw, nil
}

// store turns built inputs into payloads: an input larger than the inline limit goes to object storage
// under runs/<run>/<stage>/<batch> when a store is configured, any other stays inline.
func (e *Engine) store(ctx context.Context, run Run, stage int, inputs []json.RawMessage) ([]Payload, error) {
	out := make([]Payload, len(inputs))
	for i, raw := range inputs {
		if e.payloads == nil || int64(len(raw)) <= e.inlineLimit {
			out[i] = Payload{Inline: raw}
			continue
		}
		key := fmt.Sprintf("runs/%s/%d/%d", run.ID, stage, i)
		if err := e.payloads.Put(ctx, key, bytes.NewReader(raw), int64(len(raw))); err != nil {
			return nil, fmt.Errorf("pipelines: store input of batch %d: %w", i, err)
		}
		out[i] = Payload{Ref: key}
	}
	return out, nil
}

// previousItems concatenates the items of the previous stage's outputs, which must all be JSON arrays.
// A non-empty problem fails the run.
func (e *Engine) previousItems(ctx context.Context, outputs []Payload, current, previous v1alpha1.Stage) (items []json.RawMessage, problem string, err error) {
	for _, output := range outputs {
		raw, err := e.resolve(ctx, output)
		if err != nil {
			return nil, "", err
		}
		var batch []json.RawMessage
		if err := json.Unmarshal(raw, &batch); err != nil {
			return nil, fmt.Sprintf("stage %s: output of stage %s is not a JSON array", current.Name, previous.Name), nil
		}
		items = append(items, batch...)
	}
	return items, "", nil
}

// chunk splits items into consecutive arrays of up to size items, each marshalled as JSON.
// No items give no chunks.
func chunk(items []json.RawMessage, size int) []json.RawMessage {
	chunks := make([]json.RawMessage, 0, (len(items)+size-1)/size)
	for start := 0; start < len(items); start += size {
		// Marshalling raw JSON messages cannot fail: they were decoded from valid JSON.
		b, _ := json.Marshal(items[start:min(start+size, len(items))])
		chunks = append(chunks, b)
	}
	return chunks
}

// splitBatches splits items into min(workers, len(items)) contiguous batches, at least one,
// whose sizes differ by at most one (larger first), each marshalled as a JSON array.
func splitBatches(items []json.RawMessage, workers int) []json.RawMessage {
	n := min(max(workers, 1), max(len(items), 1))
	size, extra := len(items)/n, len(items)%n
	batches := make([]json.RawMessage, 0, n)
	start := 0
	for i := range n {
		end := start + size
		if i < extra {
			end++
		}
		batch := items[start:end]
		if batch == nil {
			batch = []json.RawMessage{}
		}
		// Marshalling raw JSON messages cannot fail: they were decoded from valid JSON.
		b, _ := json.Marshal(batch)
		batches = append(batches, b)
		start = end
	}
	return batches
}

// policyOf returns the policy the queue enforces for tasks of stage s.
func policyOf(s v1alpha1.Stage) (TaskPolicy, error) {
	p := TaskPolicy{MaxAttempts: 1}
	var err error
	if p.Timeout, err = parseOptionalDuration(s.Timeout); err != nil {
		return TaskPolicy{}, fmt.Errorf("timeout: %w", err)
	}
	if s.MaxParallel != nil {
		p.MaxParallel = int(*s.MaxParallel)
	}
	if rl := s.RateLimit; rl != nil {
		if rl.Max != nil {
			p.RateMax = int(*rl.Max)
		}
		if p.RatePeriod, err = parseOptionalDuration(rl.Period); err != nil {
			return TaskPolicy{}, fmt.Errorf("rateLimit.period: %w", err)
		}
		if rl.Pause != nil {
			if p.PauseInitial, err = rl.Pause.Initial.Parse(); err != nil {
				return TaskPolicy{}, fmt.Errorf("rateLimit.pause.initial: %w", err)
			}
			if p.PauseMax, err = rl.Pause.Max.Parse(); err != nil {
				return TaskPolicy{}, fmt.Errorf("rateLimit.pause.max: %w", err)
			}
		}
	}
	if s.Retry == nil {
		return p, nil
	}
	p.MaxAttempts = int(s.Retry.MaxAttempts)
	if b := s.Retry.Backoff; b != nil {
		if p.BackoffInitial, err = b.Initial.Parse(); err != nil {
			return TaskPolicy{}, fmt.Errorf("retry.backoff.initial: %w", err)
		}
		if b.Max != "" {
			if p.BackoffMax, err = b.Max.Parse(); err != nil {
				return TaskPolicy{}, fmt.Errorf("retry.backoff.max: %w", err)
			}
		}
		p.BackoffType = string(b.Type)
	}
	return p, nil
}

func (e *Engine) logError(ctx context.Context, msg string, err error) {
	if ctx.Err() != nil {
		return
	}
	e.metrics.tickError()
	if database.Unavailable(err) {
		// Postgres is down: the pass stops and settle logs it once, instead of one line per run.
		if e.passErr == nil {
			e.passErr = err
		}
		return
	}
	e.log.ErrorContext(ctx, msg, "error", err)
}

// fanOutWorkers is the batch count of a PerAvailableWorker stage. A managed stage has no fixed pool: the
// autoscaler sizes it to the queue, so the batches are planned for the stage's ceiling, replicas.max × capacity.
// Counting the workers registered right now would plan for zero when the stage has scaled down.
func (e *Engine) fanOutWorkers(ctx context.Context, run Run, stage v1alpha1.Stage) (int, error) {
	if w := stage.Worker; w != nil && w.Replicas != nil {
		capacity := int32(1)
		if w.Capacity != nil {
			capacity = *w.Capacity
		}
		return int(w.Replicas.Max) * int(capacity), nil
	}
	return e.queue.CountAvailableWorkers(ctx, run.Namespace, run.Name, stage.Name)
}

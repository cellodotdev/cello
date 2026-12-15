// Package pipelines records Pipeline custom resources in Postgres, runs them on their schedule or on request and serves them over HTTP.
package pipelines

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/cellodotdev/cello/api/v1alpha1"
)

// Errors the Store returns for the API's 404 outcomes.
var (
	ErrPipelineNotFound  = errors.New("pipelines: pipeline not found")
	ErrRunNotFound       = errors.New("pipelines: run not found")
	ErrPipelineSuspended = errors.New("pipelines: pipeline is suspended")
	ErrRunNotFailed      = errors.New("pipelines: run is not failed")
	// ErrConcurrencyKeyActive is returned when a run cannot be retried because another run of the
	// pipeline with the same concurrency key is running.
	ErrConcurrencyKeyActive = errors.New("pipelines: another run with the same concurrency key is running")
)

// Run states.
const (
	RunRunning   = "running"
	RunSucceeded = "succeeded"
	RunFailed    = "failed"
	RunCancelled = "cancelled"
)

// Acceptance is the Accepted condition the reconciler reported for a pipeline.
type Acceptance struct {
	Status  string // True, False or Unknown, the metav1.ConditionStatus strings
	Reason  string
	Message string
}

// Pipeline is the orchestrator's stored view of a Pipeline resource.
type Pipeline struct {
	ID         string // database id; filled by Store.DuePipelines only
	UID        string
	Namespace  string
	Name       string
	Generation int64
	Spec       json.RawMessage
	NextRunAt  *time.Time // nil: no valid schedule
	StageCount int        // filled by Store.List only
	ObservedAt time.Time
	Acceptance Acceptance // written by Upsert; read by Store.GetPipeline only
}

// Run is one execution of a pipeline's stages.
type Run struct {
	ID           string
	Namespace    string // of the pipeline
	Name         string // of the pipeline
	State        string
	Stages       []v1alpha1.Stage // copied from the pipeline when the run started
	StageIndex   int
	ErrorMessage string
	FailedTasks  int             // tasks that ended failed in the stages the run has judged
	Priority     int             // -100 to 100; higher is claimed first; tasks of the run inherit it
	Input        json.RawMessage // input of the first stage's task; null when InputRef is set; filled by Store.RunningRuns only
	InputRef     string          // object key of an input passed by reference; filled by Store.RunningRuns only
	ScheduledAt  *time.Time      // cron time the run was started for; nil: started through the API
	StartedAt    time.Time
	FinishedAt   *time.Time
	Deadline     *time.Time // when the run times out; nil: no timeout; filled by Store.RunningRuns only

	// W3C trace context of the run span; empty for runs from before tracing. TraceParentSpanID is the
	// caller's span id when the trigger carried a valid traceparent.
	Traceparent       string
	Tracestate        string
	TraceParentSpanID string
}

// The next four types mirror workers.StageTaskCount, workers.RunTask, workers.RunTaskFilter and
// workers.TaskPosition with the same fields in the same order, so that internal/app converts between them.

// StageTaskCount is the number of tasks of one run stage in one state.
type StageTaskCount struct {
	StageIndex int
	State      string
	Count      int
}

// RunTask is the listing view of a task of a run: everything except its payloads.
type RunTask struct {
	ID           string
	Name         string
	State        string
	Attempt      int
	StageIndex   int
	BatchIndex   int
	WorkerID     string // empty until the task was assigned
	AssignedAt   *time.Time
	FinishedAt   *time.Time
	ErrorMessage string
}

// RunTaskFilter selects and pages the tasks of one run in (stage, batch) order. Zero fields do not filter.
type RunTaskFilter struct {
	StageIndex *int
	State      string
	After      *TaskPosition // only tasks sorted after this one
	Limit      int
}

// TaskPosition is where a task sits in the (stage, batch) order of its run.
type TaskPosition struct {
	StageIndex, BatchIndex int
}

// QueueStat is the open work and the workers of one task name. It has the same fields, in the same order,
// as workers.QueueStat, so that internal/app converts between them.
type QueueStat struct {
	TaskName        string
	Queued          int
	Assigned        int
	OldestQueuedAge time.Duration // of the oldest queued task that is claimable now; 0 when none is
	Workers         int           // registered workers that serve the task name
	Capacity        int           // sum of their capacity
}

// RunFilter selects and pages the runs of Store.ListRuns. Zero fields do not filter; the start-time range is
// half-open: StartedAfter <= started_at < StartedBefore.
type RunFilter struct {
	Namespace, Pipeline, State  string
	StartedAfter, StartedBefore *time.Time
	Before                      *RunPosition // only runs sorted after this one, newest first
	Limit                       int
}

// RunPosition is where a run sits in the newest-first order.
type RunPosition struct {
	StartedAt time.Time
	ID        string
}

// TaskPolicy is the part of a stage's execution policy the task queue enforces. It has the same fields,
// in the same order, as workers.Policy, so that internal/app converts between them.
type TaskPolicy struct {
	MaxAttempts    int
	BackoffType    string
	BackoffInitial time.Duration
	BackoffMax     time.Duration
	Timeout        time.Duration
	MaxParallel    int
	RateMax        int
	RatePeriod     time.Duration
	PauseInitial   time.Duration
	PauseMax       time.Duration
}

// StageBatch is the tasks of one run stage: one per input, in batch order.
type StageBatch struct {
	RunID      string
	StageIndex int
	TaskName   string
	Namespace  string // of the run's pipeline
	Pipeline   string // name of the run's pipeline
	Priority   int    // of the run
	Policy     TaskPolicy
	Inputs     []Payload

	// Trace context of the stage span, which parents the tasks' deliveries; empty when the run has none.
	Traceparent string
	Tracestate  string
}

// Payload is a task input or output: the JSON itself, or the key of the object that holds it.
type Payload struct {
	Inline json.RawMessage // used when Ref is empty
	Ref    string
}

// StageProgress summarizes the tasks of one run stage.
type StageProgress struct {
	Total      int
	Succeeded  int
	Failed     int
	Cancelled  int
	FirstError string    // error of the failed task with the lowest batch index; empty when none failed
	QueuedAt   time.Time // when the stage's first task was created; zero when it has none
}

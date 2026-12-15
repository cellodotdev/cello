// Package workers implements the worker protocol: the worker registry, the task queue and task assignment.
package workers

import (
	"encoding/json"
	"errors"
	"time"
)

// Worker lifecycles, task states and queue constants of protocol v1.
const (
	LifecycleLongRunning = "long-running"
	LifecycleSingleTask  = "single-task"

	StateQueued    = "queued"
	StateAssigned  = "assigned"
	StateSucceeded = "succeeded"
	StateFailed    = "failed"
	StateCancelled = "cancelled"

	NotifyChannel    = "cello_tasks" // Postgres NOTIFY channel: a task became assignable
	RunNotifyChannel = "cello_runs"  // Postgres NOTIFY channel: a run stage finished or a task failed; payload is the run id
)

// Worker protocol versions. A registration that offers none speaks Protocol10.
const (
	Protocol10 = "1.0"
	Protocol11 = "1.1"
)

// Errors the Store returns for the protocol's 404 and 409 outcomes.
var (
	ErrWorkerNotFound  = errors.New("workers: worker not found")
	ErrWorkerDraining  = errors.New("workers: worker is draining")
	ErrTaskNotFound    = errors.New("workers: task not found")
	ErrTaskNotAssigned = errors.New("workers: task not assigned to worker")
)

// Scope is the pipeline a worker serves: it claims only the tasks of the stages of that pipeline.
type Scope struct {
	Namespace string
	Pipeline  string
}

// Session is what the API needs to know of a worker's registration to authorize and audit calls on it.
type Session struct {
	Principal string // the credential subject it registered with; "" for a session from before authentication
	Scope     *Scope // nil for an unscoped worker
}

// Registration is what a worker announces when it starts.
type Registration struct {
	Name      string
	TaskNames []string
	Capacity  int
	Lifecycle string
	// Scope restricts the worker to the tasks of one pipeline; nil: the worker claims by task name across
	// all scopes, bare tasks included.
	Scope *Scope
	// ProtocolVersion is the worker protocol version negotiated at registration.
	ProtocolVersion string
	// Principal is the subject of the credential that registered the session; later calls must present the
	// same one (ADR-0014).
	Principal string
}

// Worker is one registered worker session.
type Worker struct {
	ID              string
	Name            string
	TaskNames       []string
	Capacity        int
	ActiveTasks     int // filled by Store.ListWorkers only
	Lifecycle       string
	Scope           *Scope // nil: not scoped
	ProtocolVersion string // negotiated at registration
	Draining        bool   // finishes its assigned tasks and claims no more
	LastSeenAt      time.Time
	RegisteredAt    time.Time
}

// WorkerFilter selects workers in Store.ListWorkers. Zero fields do not filter.
type WorkerFilter struct {
	TaskName  string // workers that serve this task name
	Lifecycle string // LifecycleLongRunning or LifecycleSingleTask
	Available *bool  // true: not draining and below capacity; false: the rest
	Namespace string // workers scoped to this namespace; unscoped workers are excluded
}

// Task is one unit of work.
type Task struct {
	ID           string
	Name         string
	State        string
	Attempt      int
	Input        json.RawMessage // null when InputRef is set
	Output       json.RawMessage // null when OutputRef is set
	InputRef     string          // object key of an input passed by reference
	OutputRef    string          // object key of an output passed by reference
	ErrorMessage string
	WorkerID     string
	CreatedAt    time.Time
	AssignedAt   *time.Time
	FinishedAt   *time.Time
	Deadline     *time.Time // while assigned: when the delivery times out; nil: no timeout
	MaxAttempts  int        // counted deliveries the task may use; 1 without a retry policy
	Priority     int        // higher is claimed first; 0 for tasks queued by POST /v1/tasks

	// Set for tasks of a run stage; empty or nil for tasks queued by POST /v1/tasks.
	RunID      string
	Namespace  string // of the run's pipeline
	Pipeline   string // name of the run's pipeline
	StageIndex *int
	BatchIndex *int
	BatchCount *int // number of tasks of the stage

	// W3C trace context of the stage span, which parents the task's deliveries; empty for tasks without a trace.
	Traceparent string
	Tracestate  string
}

// StageProgress counts the tasks of one run stage by outcome.
type StageProgress struct {
	Total      int
	Succeeded  int
	Failed     int
	Cancelled  int
	FirstError string    // error of the failed task with the lowest batch index; empty when none failed
	QueuedAt   time.Time // when the stage's first task was created; zero when it has none
}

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

// Policy is the part of a stage's execution policy that the queue enforces. A zero value means
// one attempt and no backoff. The engine hands it over when it queues a stage, and the queue
// copies it onto every task of the stage.
type Policy struct {
	MaxAttempts    int
	BackoffType    string // v1alpha1.BackoffType; empty: retry at once
	BackoffInitial time.Duration
	BackoffMax     time.Duration // zero: capped at maxBackoff
	Timeout        time.Duration // limit of one delivery, from the claim; zero: none
	MaxParallel    int           // tasks of the stage queue that may be assigned at once; zero: unlimited
	RateMax        int           // claims of the stage queue allowed per RatePeriod; zero: no rate limit
	RatePeriod     time.Duration
	PauseInitial   time.Duration // first pause of the stage queue after a pauseStage signal; zero: workers cannot pause it
	PauseMax       time.Duration
}

// maxBackoff caps every retry delay and keeps the doubling from overflowing.
const maxBackoff = 30 * 24 * time.Hour

// retryDelay is the wait before the next delivery after counted attempt number attempt (1-based) failed.
func (p Policy) retryDelay(attempt int) time.Duration {
	switch p.BackoffType {
	case "Fixed":
		return p.BackoffInitial
	case "Exponential":
		limit := maxBackoff
		if p.BackoffMax > 0 {
			limit = min(limit, p.BackoffMax)
		}
		d := p.BackoffInitial
		for i := 1; i < attempt && d < limit; i++ {
			d *= 2
		}
		return min(d, limit)
	default:
		return 0
	}
}

// StageBatch is the tasks of one run stage: one per input, in batch order.
type StageBatch struct {
	RunID      string
	StageIndex int
	Name       string // task name
	Namespace  string // of the run's pipeline
	Pipeline   string // name of the run's pipeline
	Priority   int    // of the run: -100 to 100, higher is claimed first
	Policy     Policy
	Inputs     []Payload

	// Trace context of the stage span, stored on every task; empty when the run has none.
	Traceparent string
	Tracestate  string
}

// Payload is a task input or output: the JSON itself, or the key of the object that holds it.
type Payload struct {
	Inline json.RawMessage // used when Ref is empty
	Ref    string
}

// ResultRetry is the Result.State of a worker that asks for the task to be delivered again.
const ResultRetry = "retry"

// Result is a worker's report for one task. State is StateSucceeded, StateFailed or ResultRetry.
// The zero values of NonRetryable and Uncounted give the protocol defaults (retryable, counted).
type Result struct {
	State        string
	Output       json.RawMessage
	OutputRef    string // succeeded: the output was uploaded; Output is empty
	ErrorMessage string
	NonRetryable bool           // failed: the task ends failed whatever the stage's retry policy
	RetryAfter   *time.Duration // retry: wait this long instead of the stage backoff; nil: use the stage backoff
	Uncounted    bool           // retry: the delivery does not count as an attempt
	PauseStage   bool           // retry: the worker was throttled; pause the stage queue (never counts the delivery)

	timedOut bool // set by TimeOutTasks: the delivery's deadline passed
}

// Timing holds the protocol's time constants.
type Timing struct {
	HeartbeatInterval time.Duration // told to workers
	WorkerTimeout     time.Duration // silence after which a worker is removed; age after which an unacknowledged assignment is released
	PollTimeout       time.Duration // how long a poll is held
	RecheckInterval   time.Duration // a held poll re-queries this often even without a notification
	SweepInterval     time.Duration // reaper period
}

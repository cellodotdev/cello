package workers

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/cellodotdev/cello/internal/platform/auditx"
	"github.com/cellodotdev/cello/internal/platform/authn"
	"github.com/cellodotdev/cello/internal/platform/database"
	"github.com/cellodotdev/cello/internal/platform/httpx"
	"github.com/cellodotdev/cello/internal/platform/logx"
)

// Registry tracks workers.
type Registry interface {
	Register(ctx context.Context, r Registration) (string, error)
	Heartbeat(ctx context.Context, workerID string, activeTaskIDs []string, lostAfter time.Duration) (stop []string, err error)
	Deregister(ctx context.Context, workerID string) error
	Drain(ctx context.Context, workerID string) error
	ListWorkers(ctx context.Context, f WorkerFilter) ([]Worker, error)
	// WorkerSession returns the credential subject and the scope the worker registered with; the principal is ""
	// for a session from before authentication. ErrWorkerNotFound for an unknown worker.
	WorkerSession(ctx context.Context, workerID string) (Session, error)
}

// Queue stores tasks and assigns them to workers.
type Queue interface {
	Enqueue(ctx context.Context, name string, input json.RawMessage) (Task, error)
	GetTask(ctx context.Context, id string) (Task, error)
	Claim(ctx context.Context, workerID string) (tasks []Task, retryIn time.Duration, err error)
	Complete(ctx context.Context, workerID, taskID string, r Result) error
	// AssignedTask returns the task if it is assigned to the worker, or ErrTaskNotAssigned.
	AssignedTask(ctx context.Context, workerID, taskID string) (Task, error)
}

type errorResponse struct {
	Code  string `json:"code"`
	Error string `json:"error"`
}

func writeError(w http.ResponseWriter, status int, code, text string) {
	httpx.WriteJSON(w, status, errorResponse{Code: code, Error: text})
}

// drainRetryAfterSeconds is the Retry-After of a 503 shutting_down: a worker polls again at once, and the Service
// routes the poll to a replica that is not shutting down.
const drainRetryAfterSeconds = 1

// writeShuttingDown answers a poll that reached a replica which is draining.
func writeShuttingDown(w http.ResponseWriter) {
	w.Header().Set("Retry-After", strconv.Itoa(drainRetryAfterSeconds))
	writeError(w, http.StatusServiceUnavailable, "shutting_down", "this orchestrator replica is shutting down; poll again")
}

func invalid(w http.ResponseWriter, text string) {
	writeError(w, http.StatusBadRequest, "invalid_request", text)
}

// decode reads the JSON request body into v and writes the error response itself when it fails.
// Unknown fields are ignored, as the protocol requires.
func decode(w http.ResponseWriter, r *http.Request, limit int64, v any) bool {
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit)).Decode(v)
	if err == nil {
		return true
	}
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body too large")
		return false
	}
	invalid(w, "request body is not valid JSON for this endpoint")
	return false
}

// forWorker returns r with the worker id added to the log fields of its context.
func forWorker(r *http.Request, workerID string) *http.Request {
	return r.WithContext(logx.With(r.Context(), logx.KeyWorkerID, workerID))
}

// forTask returns r with the worker and task ids added to the log fields of its context.
func forTask(r *http.Request, workerID, taskID string) *http.Request {
	return r.WithContext(logx.With(r.Context(), logx.KeyWorkerID, workerID, logx.KeyTaskID, taskID))
}

func writeStoreError(w http.ResponseWriter, r *http.Request, log *slog.Logger, err error) {
	switch {
	case errors.Is(err, ErrWorkerNotFound):
		writeError(w, http.StatusNotFound, "worker_not_found", "worker not found")
	case errors.Is(err, ErrTaskNotFound):
		writeError(w, http.StatusNotFound, "task_not_found", "task not found")
	case errors.Is(err, ErrTaskNotAssigned):
		writeError(w, http.StatusConflict, "task_not_assigned", "task is not assigned to this worker")
	default:
		// An unreachable database is reported by the readiness check and the reaper, not once per request.
		unavailable := database.Unavailable(err)
		if !unavailable {
			log.ErrorContext(r.Context(), "worker protocol request failed", "method", r.Method, "path", r.URL.Path, "error", err)
		}
		httpx.WriteServerError(w, unavailable)
	}
}

// isTaskName reports whether s matches ^[a-z0-9]([-a-z0-9]*[a-z0-9])?$ and is at most 63 characters.
func isTaskName(s string) bool {
	if len(s) == 0 || len(s) > 63 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		alnum := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		edge := i == 0 || i == len(s)-1
		if !alnum && (edge || c != '-') {
			return false
		}
	}
	return true
}

type registerRequest struct {
	Name      string   `json:"name"`
	Tasks     []string `json:"tasks"`
	Capacity  *int     `json:"capacity"`
	Lifecycle string   `json:"lifecycle"`
	// Scope restricts the worker to the tasks of one pipeline. Absent or null: it claims by task name across all scopes.
	Scope *struct {
		Namespace string `json:"namespace"`
		Pipeline  string `json:"pipeline"`
	} `json:"scope"`
	// ProtocolVersions is a pointer: absent or null (a worker that predates negotiation) differs from [].
	ProtocolVersions *[]string `json:"protocolVersions"`
}

// registration validates the request and returns the Registration, or the problem as text.
func (q registerRequest) registration() (Registration, string) {
	if n := utf8.RuneCountInString(q.Name); n < 1 || n > 253 {
		return Registration{}, "name is required and at most 253 characters"
	}
	if len(q.Tasks) < 1 || len(q.Tasks) > 64 {
		return Registration{}, "tasks must list 1 to 64 task names"
	}
	seen := make(map[string]bool, len(q.Tasks))
	for _, name := range q.Tasks {
		if !isTaskName(name) {
			return Registration{}, "task name " + quote(name) + " is not a valid task name"
		}
		if seen[name] {
			return Registration{}, "task name " + quote(name) + " is listed twice"
		}
		seen[name] = true
	}
	capacity := 1
	if q.Capacity != nil {
		capacity = *q.Capacity
	}
	if capacity < 1 || capacity > 1024 {
		return Registration{}, "capacity must be between 1 and 1024"
	}
	lifecycle := q.Lifecycle
	switch lifecycle {
	case "":
		lifecycle = LifecycleLongRunning
	case LifecycleLongRunning:
	case LifecycleSingleTask:
		if capacity != 1 {
			return Registration{}, "single-task workers must have capacity 1"
		}
	default:
		return Registration{}, "lifecycle must be long-running or single-task"
	}
	version, ok := negotiateProtocol(q.ProtocolVersions)
	if !ok {
		return Registration{}, "protocolVersions offers no supported version (supported: 1.0, 1.1)"
	}
	scope, problem := q.scope()
	if problem != "" {
		return Registration{}, problem
	}
	return Registration{Name: q.Name, TaskNames: q.Tasks, Capacity: capacity, Lifecycle: lifecycle, Scope: scope, ProtocolVersion: version}, ""
}

// scope validates the request's scope: a Kubernetes namespace and pipeline name, which are the only values the
// orchestrator's tasks carry.
func (q registerRequest) scope() (*Scope, string) {
	if q.Scope == nil {
		return nil, ""
	}
	if q.Scope.Namespace == "" || q.Scope.Pipeline == "" {
		return nil, "scope needs namespace and pipeline"
	}
	if len(validation.IsDNS1123Label(q.Scope.Namespace)) > 0 {
		return nil, "scope.namespace must be a DNS-1123 label"
	}
	if len(validation.IsDNS1123Subdomain(q.Scope.Pipeline)) > 0 {
		return nil, "scope.pipeline must be a DNS-1123 subdomain"
	}
	return &Scope{Namespace: q.Scope.Namespace, Pipeline: q.Scope.Pipeline}, ""
}

// negotiateProtocol picks the newest protocol version both sides speak. offered is the request's
// protocolVersions; nil (absent or null) is a worker that predates negotiation. ok is false when
// offered names no supported version.
func negotiateProtocol(offered *[]string) (version string, ok bool) {
	if offered == nil {
		return Protocol10, true
	}
	for _, v := range []string{Protocol11, Protocol10} {
		if slices.Contains(*offered, v) {
			return v, true
		}
	}
	return "", false
}

// protocolFeatures names what the orchestrator serves at version beyond Protocol10. Never nil.
func protocolFeatures(version string) []string {
	if version != Protocol11 {
		return []string{}
	}
	return []string{"stop-list", "deadline", "result-retry", "stage-pause", "task-metadata", "drain", "payload-ref", "trace-context", "queue-scope"}
}

func quote(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

type registerResponse struct {
	WorkerID                 string   `json:"workerId"`
	HeartbeatIntervalSeconds int      `json:"heartbeatIntervalSeconds"`
	WorkerTimeoutSeconds     int      `json:"workerTimeoutSeconds"`
	PollTimeoutSeconds       int      `json:"pollTimeoutSeconds"`
	MaxInlineBytes           int64    `json:"maxInlineBytes"`  // largest request body; larger payloads go by reference
	MaxPayloadBytes          int64    `json:"maxPayloadBytes"` // largest payload by reference; 0: not supported
	ProtocolVersion          string   `json:"protocolVersion"`
	Features                 []string `json:"features"` // what the orchestrator serves at ProtocolVersion; empty for 1.0
}

func registerHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req registerRequest
		if !decode(w, r, d.MaxBodyBytes, &req) {
			return
		}
		registration, problem := req.registration()
		if problem != "" {
			invalid(w, problem)
			return
		}
		// The route is wrapped by authn.Require, so the principal is present.
		p, _ := authn.PrincipalFrom(r.Context())
		if scope := registration.Scope; scope != nil {
			auditx.Annotate(r.Context(), scope.Namespace, scope.Pipeline, "", "")
		}
		switch scope := registration.Scope; {
		case scope == nil && !p.ClusterWide:
			authn.Forbidden(w, "an unscoped worker needs a cluster-wide grant")
			return
		case scope != nil && !p.Permits(scope.Namespace):
			authn.Forbidden(w, "the credential may not work tasks of namespace "+scope.Namespace)
			return
		}
		registration.Principal = p.Subject()
		id, err := d.Registry.Register(r.Context(), registration)
		if err != nil {
			writeStoreError(w, r, d.Log, err)
			return
		}
		auditx.Annotate(r.Context(), "", "", "", id)
		httpx.WriteJSON(w, http.StatusCreated, registerResponse{
			WorkerID:                 id,
			HeartbeatIntervalSeconds: int(d.Timing.HeartbeatInterval / time.Second),
			WorkerTimeoutSeconds:     int(d.Timing.WorkerTimeout / time.Second),
			PollTimeoutSeconds:       int(d.Timing.PollTimeout / time.Second),
			MaxInlineBytes:           d.MaxBodyBytes,
			MaxPayloadBytes:          d.maxPayloadBytes(),
			ProtocolVersion:          registration.ProtocolVersion,
			Features:                 protocolFeatures(registration.ProtocolVersion),
		})
	}
}

type heartbeatResponse struct {
	StopTaskIDs []string `json:"stopTaskIds"`
}

type heartbeatRequest struct {
	ActiveTaskIDs *[]string `json:"activeTaskIds"`
}

func heartbeatHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		workerID := r.PathValue("workerId")
		if !httpx.IsUUID(workerID) {
			writeStoreError(w, r, d.Log, ErrWorkerNotFound)
			return
		}
		r = forWorker(r, workerID)
		var req heartbeatRequest
		if !decode(w, r, d.MaxBodyBytes, &req) {
			return
		}
		if req.ActiveTaskIDs == nil {
			invalid(w, "activeTaskIds is required")
			return
		}
		for _, id := range *req.ActiveTaskIDs {
			if !httpx.IsUUID(id) {
				invalid(w, "activeTaskIds must contain UUIDs")
				return
			}
		}
		stop, err := d.Registry.Heartbeat(r.Context(), workerID, *req.ActiveTaskIDs, d.Timing.WorkerTimeout)
		if err != nil {
			writeStoreError(w, r, d.Log, err)
			return
		}
		if stop == nil {
			stop = []string{}
		}
		httpx.WriteJSON(w, http.StatusOK, heartbeatResponse{StopTaskIDs: stop})
	}
}

// taskMeta is where a task came from. Every field is omitted for tasks queued by POST /v1/tasks;
// indexes are pointers so that 0 is emitted.
type taskMeta struct {
	RunID      string `json:"runId,omitempty"`
	Namespace  string `json:"namespace,omitempty"`
	Pipeline   string `json:"pipeline,omitempty"`
	Stage      string `json:"stage,omitempty"`
	StageIndex *int   `json:"stageIndex,omitempty"`
	BatchIndex *int   `json:"batchIndex,omitempty"`
	BatchCount *int   `json:"batchCount,omitempty"`
}

func newTaskMeta(t Task) taskMeta {
	m := taskMeta{
		RunID:      t.RunID,
		Namespace:  t.Namespace,
		Pipeline:   t.Pipeline,
		StageIndex: t.StageIndex,
		BatchIndex: t.BatchIndex,
		BatchCount: t.BatchCount,
	}
	if t.RunID != "" {
		m.Stage = t.Name
	}
	return m
}

type assignedTask struct {
	ID          string          `json:"id"`
	Name        string          `json:"name"`
	Input       json.RawMessage `json:"input"`
	InputRef    string          `json:"inputRef,omitempty"`
	Attempt     int             `json:"attempt"`
	MaxAttempts int             `json:"maxAttempts"`
	Priority    int             `json:"priority"`
	Deadline    *time.Time      `json:"deadline,omitempty"`
	// Traceparent is the W3C trace context of this delivery; a worker that traces continues from it.
	Traceparent string `json:"traceparent,omitempty"`
	Tracestate  string `json:"tracestate,omitempty"`
	taskMeta
}

type pollResponse struct {
	Tasks []assignedTask `json:"tasks"`
}

func pollHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		workerID := r.PathValue("workerId")
		if !httpx.IsUUID(workerID) {
			writeStoreError(w, r, d.Log, ErrWorkerNotFound)
			return
		}
		// A poll that arrives after the shutdown began must not claim a task it could not answer in time.
		select {
		case <-d.Waker.Stopped():
			writeShuttingDown(w)
			return
		default:
		}
		r = forWorker(r, workerID)
		d.Metrics.pollStarted()
		defer d.Metrics.pollEnded()
		deadline := time.NewTimer(d.Timing.PollTimeout)
		defer deadline.Stop()
		recheck := time.NewTicker(d.Timing.RecheckInterval)
		defer recheck.Stop()

		for {
			woken := d.Waker.Woken() // taken before Claim so a wake between Claim and select is not missed
			tasks, retryIn, err := d.Queue.Claim(r.Context(), workerID)
			if errors.Is(err, ErrWorkerDraining) {
				httpx.WriteJSON(w, http.StatusOK, pollResponse{Tasks: []assignedTask{}})
				return
			}
			if err != nil {
				if r.Context().Err() != nil {
					return
				}
				writeStoreError(w, r, d.Log, err)
				return
			}
			if len(tasks) > 0 {
				out := pollResponse{Tasks: make([]assignedTask, 0, len(tasks))}
				for _, t := range tasks {
					out.Tasks = append(out.Tasks, assignedTask{
						ID: t.ID, Name: t.Name, Input: t.Input, InputRef: t.InputRef, Attempt: t.Attempt, MaxAttempts: t.MaxAttempts, Priority: t.Priority,
						Deadline: t.Deadline, taskMeta: newTaskMeta(t),
						Traceparent: deliveryTraceparent(t), Tracestate: t.Tracestate,
					})
				}
				httpx.WriteJSON(w, http.StatusOK, out)
				return
			}

			var due <-chan time.Time
			var dueTimer *time.Timer
			if retryIn > 0 {
				dueTimer = time.NewTimer(retryIn)
				due = dueTimer.C
			}
			select {
			case <-r.Context().Done():
				return // client gone; nothing to write
			case <-deadline.C:
				httpx.WriteJSON(w, http.StatusOK, pollResponse{Tasks: []assignedTask{}})
				return
			case <-d.Waker.Stopped():
				writeShuttingDown(w)
				return
			case <-woken:
			case <-recheck.C:
			case <-due:
			}
			if dueTimer != nil {
				dueTimer.Stop()
			}
		}
	}
}

const (
	maxRetryAfterSeconds = 86400
	defaultRetryMessage  = "retry requested"
	// maxErrorMessageBytes bounds the error text a worker reports; the rest is cut at a character boundary.
	maxErrorMessageBytes = 4096
)

// boundedMessage cuts s to at most maxErrorMessageBytes bytes without splitting a UTF-8 character.
func boundedMessage(s string) string {
	if len(s) <= maxErrorMessageBytes {
		return s
	}
	end := maxErrorMessageBytes
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}

type resultRequest struct {
	Status string          `json:"status"`
	Output json.RawMessage `json:"output"`
	Error  *struct {
		Message string `json:"message"`
	} `json:"error"`
	OutputRef         string `json:"outputRef"`
	Retryable         *bool  `json:"retryable"`
	RetryAfterSeconds *int   `json:"retryAfterSeconds"`
	CountAttempt      *bool  `json:"countAttempt"`
	PauseStage        bool   `json:"pauseStage"`
}

func resultHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req resultRequest
		if !decode(w, r, d.MaxBodyBytes, &req) {
			return
		}
		var result Result
		switch req.Status {
		case StateSucceeded:
			if req.OutputRef != "" && len(req.Output) > 0 {
				invalid(w, "output and outputRef are mutually exclusive")
				return
			}
			result = Result{State: StateSucceeded, Output: req.Output, OutputRef: req.OutputRef}
			if len(result.Output) == 0 {
				result.Output = json.RawMessage("null")
			}
		case StateFailed:
			if req.Error == nil || req.Error.Message == "" {
				invalid(w, "error.message is required when status is failed")
				return
			}
			result = Result{State: StateFailed, ErrorMessage: boundedMessage(req.Error.Message), NonRetryable: req.Retryable != nil && !*req.Retryable}
		case ResultRetry:
			if req.RetryAfterSeconds != nil && (*req.RetryAfterSeconds < 0 || *req.RetryAfterSeconds > maxRetryAfterSeconds) {
				invalid(w, "retryAfterSeconds must be between 0 and 86400")
				return
			}
			result = Result{State: ResultRetry, ErrorMessage: defaultRetryMessage, Uncounted: req.PauseStage || (req.CountAttempt != nil && !*req.CountAttempt), PauseStage: req.PauseStage}
			if req.Error != nil && req.Error.Message != "" {
				result.ErrorMessage = boundedMessage(req.Error.Message)
			}
			if req.RetryAfterSeconds != nil {
				after := time.Duration(*req.RetryAfterSeconds) * time.Second
				result.RetryAfter = &after
			}
		default:
			invalid(w, "status must be succeeded, failed or retry")
			return
		}

		workerID, taskID := r.PathValue("workerId"), r.PathValue("taskId")
		if !httpx.IsUUID(workerID) || !httpx.IsUUID(taskID) {
			writeStoreError(w, r, d.Log, ErrTaskNotAssigned)
			return
		}
		r = forTask(r, workerID, taskID)
		if result.OutputRef != "" && result.OutputRef != outputKey(taskID) {
			invalid(w, "outputRef does not belong to this task")
			return
		}
		if err := d.Queue.Complete(r.Context(), workerID, taskID, result); err != nil {
			writeStoreError(w, r, d.Log, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func drainHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		workerID := r.PathValue("workerId")
		if !httpx.IsUUID(workerID) {
			writeStoreError(w, r, d.Log, ErrWorkerNotFound)
			return
		}
		r = forWorker(r, workerID)
		if err := d.Registry.Drain(r.Context(), workerID); err != nil {
			writeStoreError(w, r, d.Log, err)
			return
		}
		d.Waker.Wake() // a poll held for this worker answers at once
		w.WriteHeader(http.StatusNoContent)
	}
}

func deregisterHandler(reg Registry, log *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if workerID := r.PathValue("workerId"); httpx.IsUUID(workerID) {
			r = forWorker(r, workerID)
			if err := reg.Deregister(r.Context(), workerID); err != nil {
				writeStoreError(w, r, log, err)
				return
			}
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

type scopeResponse struct {
	Namespace string `json:"namespace"`
	Pipeline  string `json:"pipeline"`
}

type workerResponse struct {
	ID              string         `json:"id"`
	Name            string         `json:"name"`
	Tasks           []string       `json:"tasks"`
	Capacity        int            `json:"capacity"`
	ActiveTasks     int            `json:"activeTasks"`
	Available       bool           `json:"available"`
	Lifecycle       string         `json:"lifecycle"`
	Draining        bool           `json:"draining"`
	Scope           *scopeResponse `json:"scope,omitempty"`
	ProtocolVersion string         `json:"protocolVersion"`
	RegisteredAt    time.Time      `json:"registeredAt"`
	LastSeenAt      time.Time      `json:"lastSeenAt"`
}

type workerListResponse struct {
	Workers []workerResponse `json:"workers"`
}

// parseWorkerFilter reads the query of GET /v1/workers. problem is the text of the 400 answer.
func parseWorkerFilter(q url.Values) (f WorkerFilter, problem string) {
	f.Namespace = q.Get("namespace")
	f.TaskName = q.Get("taskName")
	if f.TaskName != "" && !isTaskName(f.TaskName) {
		return WorkerFilter{}, "taskName must be a valid task name"
	}
	switch lifecycle := q.Get("lifecycle"); lifecycle {
	case "":
	case LifecycleLongRunning, LifecycleSingleTask:
		f.Lifecycle = lifecycle
	default:
		return WorkerFilter{}, "lifecycle must be long-running or single-task"
	}
	switch available := q.Get("available"); available {
	case "":
	case "true", "false":
		v := available == "true"
		f.Available = &v
	default:
		return WorkerFilter{}, "available must be true or false"
	}
	return f, ""
}

func listWorkersHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		filter, problem := parseWorkerFilter(r.URL.Query())
		if problem != "" {
			invalid(w, problem)
			return
		}
		p, _ := authn.PrincipalFrom(r.Context())
		namespace, ok := p.ListNamespace(filter.Namespace)
		if !ok {
			httpx.WriteJSON(w, http.StatusOK, workerListResponse{Workers: []workerResponse{}})
			return
		}
		filter.Namespace = namespace
		ws, err := d.Registry.ListWorkers(r.Context(), filter)
		if err != nil {
			writeStoreError(w, r, d.Log, err)
			return
		}
		out := workerListResponse{Workers: make([]workerResponse, 0, len(ws))}
		for _, wk := range ws {
			var scope *scopeResponse
			if wk.Scope != nil {
				scope = &scopeResponse{Namespace: wk.Scope.Namespace, Pipeline: wk.Scope.Pipeline}
			}
			out.Workers = append(out.Workers, workerResponse{
				ID:              wk.ID,
				Name:            wk.Name,
				Tasks:           wk.TaskNames,
				Capacity:        wk.Capacity,
				ActiveTasks:     wk.ActiveTasks,
				Available:       !wk.Draining && wk.ActiveTasks < wk.Capacity,
				Lifecycle:       wk.Lifecycle,
				Draining:        wk.Draining,
				Scope:           scope,
				ProtocolVersion: wk.ProtocolVersion,
				RegisteredAt:    wk.RegisteredAt,
				LastSeenAt:      wk.LastSeenAt,
			})
		}
		httpx.WriteJSON(w, http.StatusOK, out)
	}
}

type taskError struct {
	Message string `json:"message"`
}

type taskResponse struct {
	ID          string          `json:"id"`
	Name        string          `json:"name"`
	State       string          `json:"state"`
	Attempt     int             `json:"attempt"`
	MaxAttempts int             `json:"maxAttempts"`
	Priority    int             `json:"priority"`
	Input       json.RawMessage `json:"input,omitempty"` // payload readers only; a null input is "null", which is not empty
	InputRef    string          `json:"inputRef,omitempty"`
	Output      json.RawMessage `json:"output,omitempty"`
	OutputRef   string          `json:"outputRef,omitempty"`
	Error       *taskError      `json:"error,omitempty"`
	WorkerID    string          `json:"workerId,omitempty"`
	CreatedAt   time.Time       `json:"createdAt"`
	AssignedAt  *time.Time      `json:"assignedAt,omitempty"`
	FinishedAt  *time.Time      `json:"finishedAt,omitempty"`
	Deadline    *time.Time      `json:"deadline,omitempty"`
	taskMeta
}

// newTaskResponse is the API view of a task. Input, output and their references are the task's payloads and are
// included only for payloads readers (ADR-0016).
func newTaskResponse(t Task, payloads bool) taskResponse {
	out := taskResponse{
		ID:          t.ID,
		Name:        t.Name,
		State:       t.State,
		Attempt:     t.Attempt,
		MaxAttempts: t.MaxAttempts,
		Priority:    t.Priority,
		WorkerID:    t.WorkerID,
		CreatedAt:   t.CreatedAt,
		AssignedAt:  t.AssignedAt,
		FinishedAt:  t.FinishedAt,
		Deadline:    t.Deadline,
		taskMeta:    newTaskMeta(t),
	}
	if payloads {
		out.Input, out.InputRef, out.Output, out.OutputRef = t.Input, t.InputRef, t.Output, t.OutputRef
	}
	if t.ErrorMessage != "" {
		out.Error = &taskError{Message: t.ErrorMessage}
	}
	return out
}

type enqueueRequest struct {
	Name  string          `json:"name"`
	Input json.RawMessage `json:"input"`
}

func enqueueHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !d.BareTasks {
			writeError(w, http.StatusNotFound, "not_found", "not found")
			return
		}
		// A bare task has no namespace to authorize against.
		p, _ := authn.PrincipalFrom(r.Context())
		if !p.ClusterWide {
			authn.Forbidden(w, "queuing a bare task needs a cluster-wide grant")
			return
		}
		var req enqueueRequest
		if !decode(w, r, d.MaxBodyBytes, &req) {
			return
		}
		if !isTaskName(req.Name) {
			invalid(w, "name must be a valid task name")
			return
		}
		input := req.Input
		if len(input) == 0 {
			input = json.RawMessage("null")
		}
		t, err := d.Queue.Enqueue(r.Context(), req.Name, input)
		if err != nil {
			writeStoreError(w, r, d.Log, err)
			return
		}
		httpx.WriteJSON(w, http.StatusCreated, newTaskResponse(t, p.PayloadReader))
	}
}

func getTaskHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("taskId")
		if !httpx.IsUUID(id) {
			writeStoreError(w, r, d.Log, ErrTaskNotFound)
			return
		}
		t, err := d.Queue.GetTask(r.Context(), id)
		if err != nil {
			writeStoreError(w, r, d.Log, err)
			return
		}
		// A task of another namespace, and a bare task, is as good as absent for this caller.
		p, _ := authn.PrincipalFrom(r.Context())
		if !p.Permits(t.Namespace) {
			writeStoreError(w, r, d.Log, ErrTaskNotFound)
			return
		}
		httpx.WriteJSON(w, http.StatusOK, newTaskResponse(t, p.PayloadReader))
	}
}

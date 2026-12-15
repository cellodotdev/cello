package pipelines

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/cellodotdev/cello/api/v1alpha1"
	"github.com/cellodotdev/cello/internal/platform/auditx"
	"github.com/cellodotdev/cello/internal/platform/authn"
	"github.com/cellodotdev/cello/internal/platform/database"
	"github.com/cellodotdev/cello/internal/platform/httpx"
	"github.com/cellodotdev/cello/internal/platform/logx"
	"github.com/cellodotdev/cello/internal/platform/tracing"
)

func writeError(w http.ResponseWriter, status int, code, text string) {
	httpx.WriteJSON(w, status, map[string]string{"code": code, "error": text})
}

// principalOf returns the caller. Every route is wrapped by authn.Require, so it is present.
func principalOf(r *http.Request) authn.Principal {
	p, _ := authn.PrincipalFrom(r.Context())
	return p
}

// permittedRun reads the run named by the path and answers for the caller: a run that does not exist and a run of a
// namespace the caller may not act in are both 404, so that ids of other namespaces cannot be probed. ok is false
// when the response has been written.
func (d Deps) permittedRun(w http.ResponseWriter, r *http.Request) (Run, bool) {
	id := r.PathValue("runId")
	if !httpx.IsUUID(id) {
		writeError(w, http.StatusNotFound, "run_not_found", "run not found")
		return Run{}, false
	}
	run, err := d.Trigger.GetRun(r.Context(), id)
	if errors.Is(err, ErrRunNotFound) {
		writeError(w, http.StatusNotFound, "run_not_found", "run not found")
		return Run{}, false
	}
	if err != nil {
		d.serverError(r.Context(), w, "get run failed", err, "run_id", id)
		return Run{}, false
	}
	// The record names the run's namespace whether or not the caller may act in it.
	auditx.Annotate(r.Context(), run.Namespace, run.Name, run.ID, "")
	if !principalOf(r).Permits(run.Namespace) {
		writeError(w, http.StatusNotFound, "run_not_found", "run not found")
		return Run{}, false
	}
	return run, true
}

// Limiter decides whether a caller may start another run now. internal/platform/ratelimit implements it.
type Limiter interface {
	// Allow takes a token of key; when there is none it returns false and how long until there is one.
	Allow(key string) (ok bool, retryAfter time.Duration)
}

// limited answers 429 to a caller that started runs faster than the limiter allows. The key is the caller's
// username: authentication is mandatory on /v1, so a request always has a principal and the remote-address
// fallback that a limiter for anonymous callers would need never applies.
func (d Deps) limited(next http.HandlerFunc) http.HandlerFunc {
	if d.TriggerLimit == nil {
		return next
	}
	return func(w http.ResponseWriter, r *http.Request) {
		ok, retryAfter := d.TriggerLimit.Allow(principalOf(r).Username)
		if !ok {
			seconds := max(int(math.Ceil(retryAfter.Seconds())), 1)
			w.Header().Set("Retry-After", strconv.Itoa(seconds))
			writeError(w, http.StatusTooManyRequests, "rate_limited", "too many runs triggered; retry later")
			return
		}
		next(w, r)
	}
}

// Lister returns the stored pipelines.
type Lister interface {
	// List returns the pipelines of the namespace; an empty namespace lists all.
	List(ctx context.Context, namespace string) ([]Pipeline, error)
	// GetPipeline returns the pipeline, or ErrPipelineNotFound.
	GetPipeline(ctx context.Context, namespace, name string) (Pipeline, error)
}

type pipelineSummary struct {
	Namespace  string    `json:"namespace"`
	Name       string    `json:"name"`
	Generation int64     `json:"generation"`
	StageCount int       `json:"stageCount"`
	ObservedAt time.Time `json:"observedAt"`
}

type listResponse struct {
	Pipelines []pipelineSummary `json:"pipelines"`
}

func listHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		namespace, ok := principalOf(r).ListNamespace(r.URL.Query().Get("namespace"))
		if !ok {
			httpx.WriteJSON(w, http.StatusOK, listResponse{Pipelines: []pipelineSummary{}})
			return
		}
		ps, err := d.Pipelines.List(r.Context(), namespace)
		if err != nil {
			d.serverError(r.Context(), w, "list pipelines failed", err)
			return
		}
		out := listResponse{Pipelines: make([]pipelineSummary, 0, len(ps))}
		for _, p := range ps {
			out.Pipelines = append(out.Pipelines, newPipelineSummary(p))
		}
		httpx.WriteJSON(w, http.StatusOK, out)
	}
}

// recentRunLimit is how many runs the pipeline detail lists.
const recentRunLimit = 10

type pipelineStage struct {
	Name    string   `json:"name"`
	Image   string   `json:"image"`
	Command []string `json:"command,omitempty"`
	FanOut  string   `json:"fanOut,omitempty"`
}

type acceptance struct {
	Status  string `json:"status"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

type pipelineDetail struct {
	pipelineSummary
	Schedule   string          `json:"schedule,omitempty"`
	NextRunAt  *time.Time      `json:"nextRunAt,omitempty"` // absent: no valid schedule, or suspended
	Suspended  bool            `json:"suspended"`
	Accepted   acceptance      `json:"accepted"`
	Stages     []pipelineStage `json:"stages"`
	RecentRuns []runSummary    `json:"recentRuns"` // newest first
}

func newPipelineSummary(p Pipeline) pipelineSummary {
	return pipelineSummary{Namespace: p.Namespace, Name: p.Name, Generation: p.Generation, StageCount: p.StageCount, ObservedAt: p.ObservedAt}
}

func pipelineHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		namespace, name := r.PathValue("namespace"), r.PathValue("name")
		if !principalOf(r).Permits(namespace) {
			authn.Forbidden(w, "the credential may not act in namespace "+namespace)
			return
		}
		p, err := d.Pipelines.GetPipeline(ctx, namespace, name)
		if errors.Is(err, ErrPipelineNotFound) {
			writeError(w, http.StatusNotFound, "pipeline_not_found", "pipeline not found")
			return
		}
		if err != nil {
			d.serverError(ctx, w, "get pipeline failed", err)
			return
		}
		var spec v1alpha1.PipelineSpec
		if err := json.Unmarshal(p.Spec, &spec); err != nil {
			d.Log.ErrorContext(ctx, "get pipeline: decode spec failed", "error", err)
			writeError(w, http.StatusInternalServerError, "internal", "internal error")
			return
		}
		runs, _, err := d.Runs.ListRuns(ctx, RunFilter{Namespace: namespace, Pipeline: name, Limit: recentRunLimit})
		if err != nil {
			d.serverError(ctx, w, "get pipeline: list runs failed", err)
			return
		}
		out := pipelineDetail{
			pipelineSummary: newPipelineSummary(p),
			Schedule:        spec.Schedule,
			NextRunAt:       p.NextRunAt,
			Suspended:       spec.Suspend,
			Accepted:        acceptance(p.Acceptance),
			Stages:          make([]pipelineStage, len(spec.Stages)),
			RecentRuns:      make([]runSummary, len(runs)),
		}
		for i, s := range spec.Stages {
			out.Stages[i] = pipelineStage{Name: s.Name, Image: s.Image, Command: s.Command, FanOut: string(s.FanOut)}
		}
		for i, run := range runs {
			out.RecentRuns[i] = newRunSummary(run)
		}
		httpx.WriteJSON(w, http.StatusOK, out)
	}
}

// RunLister returns the runs matching a filter, newest first. more reports that older matches exist.
type RunLister interface {
	ListRuns(ctx context.Context, f RunFilter) (runs []Run, more bool, err error)
}

const (
	defaultRunLimit = 50
	maxRunLimit     = 200
)

type runSummary struct {
	ID          string     `json:"id"`
	Namespace   string     `json:"namespace"`
	Pipeline    string     `json:"pipeline"`
	State       string     `json:"state"`
	Stage       string     `json:"stage"` // name of the stage the run is at
	StageIndex  int        `json:"stageIndex"`
	StageCount  int        `json:"stageCount"`
	Error       string     `json:"error,omitempty"`
	FailedTasks int        `json:"failedTasks"` // tasks that failed in the stages the run has judged
	Priority    int        `json:"priority"`
	ScheduledAt *time.Time `json:"scheduledAt,omitempty"` // absent: started through the API
	StartedAt   time.Time  `json:"startedAt"`
	FinishedAt  *time.Time `json:"finishedAt,omitempty"`
}

type runsResponse struct {
	Runs       []runSummary `json:"runs"`
	NextCursor string       `json:"nextCursor,omitempty"` // only when older matching runs exist
}

// parseRunFilter reads the query of GET /v1/runs. problem is the text of the 400 answer, empty when the
// query is valid. Empty values count as absent and unknown parameters are ignored.
func parseRunFilter(q url.Values) (f RunFilter, problem string) {
	f = RunFilter{Namespace: q.Get("namespace"), Pipeline: q.Get("pipeline"), Limit: defaultRunLimit}
	if raw := q.Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > maxRunLimit {
			return RunFilter{}, "limit must be an integer between 1 and 200"
		}
		f.Limit = n
	}
	switch state := q.Get("state"); state {
	case "":
	case RunRunning, RunSucceeded, RunFailed, RunCancelled:
		f.State = state
	default:
		return RunFilter{}, "state must be running, succeeded, failed or cancelled"
	}
	for _, p := range []struct {
		name string
		dest **time.Time
	}{{"startedAfter", &f.StartedAfter}, {"startedBefore", &f.StartedBefore}} {
		raw := q.Get(p.name)
		if raw == "" {
			continue
		}
		t, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			return RunFilter{}, p.name + " must be an RFC 3339 timestamp"
		}
		*p.dest = &t
	}
	if raw := q.Get("cursor"); raw != "" {
		pos, err := runPosition(raw)
		if err != nil {
			return RunFilter{}, "cursor is not valid"
		}
		f.Before = &pos
	}
	return f, ""
}

func runsHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		filter, problem := parseRunFilter(r.URL.Query())
		if problem != "" {
			writeError(w, http.StatusBadRequest, "invalid_request", problem)
			return
		}
		namespace, ok := principalOf(r).ListNamespace(filter.Namespace)
		if !ok {
			httpx.WriteJSON(w, http.StatusOK, runsResponse{Runs: []runSummary{}})
			return
		}
		filter.Namespace = namespace
		runs, more, err := d.Runs.ListRuns(r.Context(), filter)
		if err != nil {
			d.serverError(r.Context(), w, "list runs failed", err)
			return
		}
		out := runsResponse{Runs: make([]runSummary, 0, len(runs))}
		for _, run := range runs {
			out.Runs = append(out.Runs, newRunSummary(run))
		}
		if more && len(runs) > 0 {
			last := runs[len(runs)-1]
			out.NextCursor = encodeCursor(runCursor{StartedAt: last.StartedAt, ID: last.ID})
		}
		httpx.WriteJSON(w, http.StatusOK, out)
	}
}

func newRunSummary(run Run) runSummary {
	var stage string
	if run.StageIndex < len(run.Stages) {
		stage = run.Stages[run.StageIndex].Name
	}
	return runSummary{
		ID:          run.ID,
		Namespace:   run.Namespace,
		Pipeline:    run.Name,
		State:       run.State,
		Stage:       stage,
		StageIndex:  run.StageIndex,
		StageCount:  len(run.Stages),
		Error:       run.ErrorMessage,
		FailedTasks: run.FailedTasks,
		Priority:    run.Priority,
		ScheduledAt: run.ScheduledAt,
		StartedAt:   run.StartedAt,
		FinishedAt:  run.FinishedAt,
	}
}

// RunTrigger starts runs on request and returns single runs.
type RunTrigger interface {
	TriggerRun(ctx context.Context, namespace, name string, o TriggerOptions) (run Run, created bool, err error)
	GetRun(ctx context.Context, id string) (Run, error)
}

// bodyOverhead is what a trigger body may carry besides the input.
const bodyOverhead = 4096

const (
	maxIdempotencyKey = 255
	maxConcurrencyKey = 255
	maxPriority       = 100
)

type triggerRequest struct {
	Input    json.RawMessage `json:"input"`
	Priority json.RawMessage `json:"priority"`
}

// priority returns the requested priority; absent or null is 0. ok is false for a value that is not an
// integer between -maxPriority and maxPriority.
func (r triggerRequest) priority() (priority int, ok bool) {
	if len(r.Priority) == 0 || string(r.Priority) == "null" {
		return 0, true
	}
	if err := json.Unmarshal(r.Priority, &priority); err != nil || priority < -maxPriority || priority > maxPriority {
		return 0, false
	}
	return priority, true
}

func triggerHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if namespace := r.PathValue("namespace"); !principalOf(r).Permits(namespace) {
			authn.Forbidden(w, "the credential may not act in namespace "+namespace)
			return
		}
		key := r.Header.Get("Idempotency-Key")
		if len(key) > maxIdempotencyKey {
			writeError(w, http.StatusBadRequest, "invalid_request", "Idempotency-Key must be at most 255 characters")
			return
		}

		concurrencyKey := r.Header.Get("Concurrency-Key")
		if len(concurrencyKey) > maxConcurrencyKey {
			writeError(w, http.StatusBadRequest, "invalid_request", "Concurrency-Key must be at most 255 characters")
			return
		}

		// With object storage the body may carry an input up to MaxPayloadBytes plus the other fields.
		bodyLimit := d.MaxBodyBytes
		if d.Payloads != nil {
			bodyLimit = d.MaxPayloadBytes + bodyOverhead
		}
		var req triggerRequest
		err := json.NewDecoder(http.MaxBytesReader(w, r.Body, bodyLimit)).Decode(&req)
		if err != nil && !errors.Is(err, io.EOF) {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body too large")
				return
			}
			writeError(w, http.StatusBadRequest, "invalid_request", "request body is not valid JSON for this endpoint")
			return
		}
		priority, ok := req.priority()
		if !ok {
			writeError(w, http.StatusBadRequest, "invalid_request", "priority must be an integer between -100 and 100")
			return
		}
		input := req.Input
		if len(input) == 0 {
			input = json.RawMessage("null")
		}

		ctx := r.Context()
		options := TriggerOptions{Input: input, IdempotencyKey: key, ConcurrencyKey: concurrencyKey, Priority: priority}
		// A caller's valid traceparent makes the run span its child; any other request starts a new trace.
		if incoming, state := tracing.Incoming(r.Header); incoming != "" {
			options.Traceparent, options.Tracestate, options.TraceParentSpanID = tracing.ChildOf(incoming), state, tracing.SpanID(incoming)
		} else {
			options.Traceparent = tracing.NewTraceparent()
		}
		if d.Payloads != nil {
			if int64(len(input)) > d.MaxPayloadBytes {
				writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body too large")
				return
			}
			if int64(len(input)) > d.MaxBodyBytes {
				ref, err := d.storeInput(ctx, input)
				if err != nil {
					d.Log.ErrorContext(ctx, "store trigger input failed", "error", err)
					writeError(w, http.StatusInternalServerError, "internal", "internal error")
					return
				}
				options.Input, options.InputRef = json.RawMessage("null"), ref
			}
		}
		run, created, err := d.Trigger.TriggerRun(ctx, r.PathValue("namespace"), r.PathValue("name"), options)
		if options.InputRef != "" && (err != nil || !created) {
			// The run does not use the object: an existing run keeps the input it was started with.
			d.deleteInput(ctx, options.InputRef)
		}
		if errors.Is(err, ErrPipelineNotFound) {
			writeError(w, http.StatusNotFound, "pipeline_not_found", "pipeline not found")
			return
		}
		if errors.Is(err, ErrPipelineSuspended) {
			writeError(w, http.StatusConflict, "pipeline_suspended", "pipeline is suspended")
			return
		}
		if err != nil {
			d.serverError(ctx, w, "trigger run failed", err)
			return
		}
		status := http.StatusOK
		if created {
			d.Metrics.runStarted(run.Namespace, run.Name, TriggerAPI)
			d.Log.InfoContext(ctx, "run triggered", logx.KeyRunID, run.ID, logx.KeyNamespace, run.Namespace, logx.KeyPipeline, run.Name)
			status = http.StatusCreated
		}
		httpx.WriteJSON(w, status, newRunSummary(run))
	}
}

// RunTaskReader reads the tasks of runs for the API. internal/app adapts the task queue to it.
type RunTaskReader interface {
	// StageTaskCounts returns the number of tasks per stage and state; stages without tasks are absent.
	StageTaskCounts(ctx context.Context, runID string) ([]StageTaskCount, error)
	// ListRunTasks returns the tasks of the run in (stage, batch) order; more reports that later matches exist.
	ListRunTasks(ctx context.Context, runID string, f RunTaskFilter) (tasks []RunTask, more bool, err error)
}

// stageTaskCounts is the number of tasks of one stage per state.
type stageTaskCounts struct {
	Queued    int `json:"queued"`
	Assigned  int `json:"assigned"`
	Succeeded int `json:"succeeded"`
	Failed    int `json:"failed"`
	Cancelled int `json:"cancelled"`
}

type runStage struct {
	Index int             `json:"index"`
	Name  string          `json:"name"`
	Total int             `json:"total"`
	Tasks stageTaskCounts `json:"tasks"`
}

// runDetail is a run with the task counts of each of its stages.
type runDetail struct {
	runSummary
	Stages []runStage `json:"stages"`
}

func newRunDetail(run Run, counts []StageTaskCount) runDetail {
	stages := make([]runStage, len(run.Stages))
	for i, s := range run.Stages {
		stages[i] = runStage{Index: i, Name: s.Name}
	}
	for _, c := range counts {
		if c.StageIndex < 0 || c.StageIndex >= len(stages) {
			continue
		}
		s := &stages[c.StageIndex]
		s.Total += c.Count
		switch c.State {
		case "queued":
			s.Tasks.Queued += c.Count
		case "assigned":
			s.Tasks.Assigned += c.Count
		case "succeeded":
			s.Tasks.Succeeded += c.Count
		case "failed":
			s.Tasks.Failed += c.Count
		case "cancelled":
			s.Tasks.Cancelled += c.Count
		}
	}
	return runDetail{runSummary: newRunSummary(run), Stages: stages}
}

func getRunHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		run, ok := d.permittedRun(w, r)
		if !ok {
			return
		}
		counts, err := d.TaskReader.StageTaskCounts(ctx, run.ID)
		if err != nil {
			d.serverError(ctx, w, "get run: count tasks failed", err)
			return
		}
		httpx.WriteJSON(w, http.StatusOK, newRunDetail(run, counts))
	}
}

// RunController changes the state of runs on request. *Store implements it.
type RunController interface {
	CancelRun(ctx context.Context, id string) (run Run, cancelled bool, err error)
	// RetryRun makes the failed run running again; a non-empty traceparent becomes its new run span context.
	RetryRun(ctx context.Context, id string, requeuedFailed int, traceparent string) (Run, error)
}

// RunTasks acts on the tasks of a run. internal/app adapts the task queue to it.
type RunTasks interface {
	CancelRunTasks(ctx context.Context, runID string) error
	// RequeueFailedStage puts the failed and cancelled tasks of the stage back in the queue with a fresh
	// attempt count and returns how many of them had failed.
	// The re-queued tasks get stageTraceparent, the trace context of the stage span after a retry; it is
	// empty when the run has no trace context.
	RequeueFailedStage(ctx context.Context, runID string, stageIndex int, stageTraceparent string) (failed int, err error)
	StageProgress(ctx context.Context, runID string, stageIndex int) (StageProgress, error)
}

func retryRunHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		run, ok := d.permittedRun(w, r)
		if !ok {
			return
		}
		if run.State != RunFailed {
			writeError(w, http.StatusConflict, "run_not_failed", "only failed runs can be retried")
			return
		}
		ctx = logx.With(ctx, logx.KeyRunID, run.ID, logx.KeyNamespace, run.Namespace, logx.KeyPipeline, run.Name)

		// Tasks first, then the run: if this process dies in between, the run is still failed and the
		// queue's sweep cancels the re-queued tasks, so that a later retry starts clean.
		// A retried run gets a new run span; the stage's re-queued tasks continue under it.
		runTraceparent := tracing.ChildOf(run.Traceparent)
		failed, err := d.Tasks.RequeueFailedStage(ctx, run.ID, run.StageIndex, stageTraceparent(runTraceparent, run.StageIndex))
		if err != nil {
			d.serverError(ctx, w, "retry run: requeue failed stage failed", err)
			return
		}
		retried, err := d.Control.RetryRun(ctx, run.ID, failed, runTraceparent)
		switch {
		case errors.Is(err, ErrConcurrencyKeyActive):
			// The run stays failed: take the tasks back, workers must not run them.
			if cancelErr := d.Tasks.CancelRunTasks(ctx, run.ID); cancelErr != nil {
				d.Log.ErrorContext(ctx, "retry run: cancel requeued tasks failed", "error", cancelErr)
			}
			writeError(w, http.StatusConflict, "concurrency_key_active", "another run with the same concurrency key is running")
			return
		case errors.Is(err, ErrRunNotFailed):
			// A concurrent retry won; its tasks are the ones now queued.
			writeError(w, http.StatusConflict, "run_not_failed", "only failed runs can be retried")
			return
		case errors.Is(err, ErrRunNotFound):
			writeError(w, http.StatusNotFound, "run_not_found", "run not found")
			return
		case err != nil:
			d.serverError(ctx, w, "retry run failed", err)
			return
		}
		d.Log.InfoContext(ctx, "run retried", "stage_index", retried.StageIndex)
		httpx.WriteJSON(w, http.StatusOK, newRunSummary(retried))
	}
}

func cancelRunHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		current, ok := d.permittedRun(w, r)
		if !ok {
			return
		}
		ctx := logx.With(r.Context(), logx.KeyRunID, current.ID)
		run, cancelled, err := d.Control.CancelRun(ctx, current.ID)
		if errors.Is(err, ErrRunNotFound) {
			writeError(w, http.StatusNotFound, "run_not_found", "run not found")
			return
		}
		if err != nil {
			d.serverError(ctx, w, "cancel run failed", err)
			return
		}
		if cancelled {
			d.Metrics.runFinished(run, RunCancelled, *run.FinishedAt)
			d.recordCancelledSpans(ctx, run)
			d.Log.InfoContext(ctx, "run cancelled", logx.KeyNamespace, run.Namespace, logx.KeyPipeline, run.Name)
			// The run is already cancelled; the worker queue's sweep cancels its tasks if this call fails.
			if err := d.Tasks.CancelRunTasks(ctx, run.ID); err != nil {
				d.Log.ErrorContext(ctx, "cancel run tasks failed", "error", err)
			}
		}
		httpx.WriteJSON(w, http.StatusOK, newRunSummary(run))
	}
}

// recordCancelledSpans exports the spans of a run that was just cancelled: its current stage, if that has
// tasks, and the run itself.
func (d Deps) recordCancelledSpans(ctx context.Context, run Run) {
	if d.Spans == nil || run.Traceparent == "" {
		return
	}
	progress, err := d.Tasks.StageProgress(ctx, run.ID, run.StageIndex)
	if err != nil {
		d.Log.ErrorContext(ctx, "cancel run: read stage progress failed", "error", err)
	} else {
		recordStageSpan(ctx, d.Spans, run, run.StageIndex, progress, "", *run.FinishedAt)
	}
	recordRunSpan(ctx, d.Spans, run, RunCancelled, "", *run.FinishedAt)
}

// storeInput stores a trigger input in object storage under a new random key and returns the key.
func (d Deps) storeInput(ctx context.Context, input json.RawMessage) (string, error) {
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return "", fmt.Errorf("pipelines: input key: %w", err)
	}
	key := "inputs/" + hex.EncodeToString(random[:])
	if err := d.Payloads.Put(ctx, key, bytes.NewReader(input), int64(len(input))); err != nil {
		return "", fmt.Errorf("pipelines: store input: %w", err)
	}
	return key, nil
}

// deleteInput removes a trigger input that no run references, best effort.
func (d Deps) deleteInput(ctx context.Context, key string) {
	// The request may be cancelled, but the object must go.
	if err := d.Payloads.Delete(context.WithoutCancel(ctx), key); err != nil {
		d.Log.WarnContext(ctx, "delete unused trigger input failed", "key", key, "error", err)
	}
}

// serverError answers a failed store call: 503 unavailable with Retry-After while Postgres cannot be reached, which the
// readiness check, the engine and the reaper already report and which would flood the log request by request, and a logged
// 500 otherwise.
func (d Deps) serverError(ctx context.Context, w http.ResponseWriter, msg string, err error, attrs ...any) {
	unavailable := database.Unavailable(err)
	if !unavailable {
		d.Log.ErrorContext(ctx, msg, append(attrs, "error", err)...)
	}
	httpx.WriteServerError(w, unavailable)
}

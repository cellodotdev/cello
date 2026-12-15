//go:build integration

package app

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/cellodotdev/cello/internal/platform/tracing"
	"github.com/cellodotdev/cello/internal/workers"
)

const (
	callerTraceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	callerTraceID     = "4bf92f3577b34da6a3ce929d0e0e4736"
	callerSpanID      = "00f067aa0ba902b7"
)

// triggerOverHTTP starts a run through the API with the given extra headers and returns its id.
func (h *harness) triggerOverHTTP(name string, header http.Header) string {
	h.t.Helper()
	req := httptest.NewRequestWithContext(h.ctx, http.MethodPost, "/v1/pipelines/"+itestNamespace+"/"+name+"/runs", strings.NewReader(`{"input":{}}`))
	for k, v := range header {
		req.Header[k] = v
	}
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, req)
	var run struct {
		ID string `json:"id"`
	}
	if rec.Code != http.StatusCreated || json.Unmarshal(rec.Body.Bytes(), &run) != nil {
		h.t.Fatalf("trigger = %d %s", rec.Code, rec.Body)
	}
	return run.ID
}

// pollOverHTTP polls as the worker and returns the tasks of the response.
func (h *harness) pollOverHTTP(workerID string) []struct {
	ID          string `json:"id"`
	Traceparent string `json:"traceparent"`
} {
	h.t.Helper()
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, httptest.NewRequestWithContext(h.ctx, http.MethodPost, "/v1/workers/"+workerID+"/poll", nil))
	var body struct {
		Tasks []struct {
			ID          string `json:"id"`
			Traceparent string `json:"traceparent"`
		} `json:"tasks"`
	}
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &body) != nil {
		h.t.Fatalf("poll = %d %s", rec.Code, rec.Body)
	}
	return body.Tasks
}

func (h *harness) runTrace(id string) (traceparent, parentSpanID string) {
	h.t.Helper()
	err := h.db.QueryRowContext(h.ctx, `SELECT COALESCE(traceparent, ''), COALESCE(trace_parent_span_id, '') FROM runs WHERE id = $1`, id).Scan(&traceparent, &parentSpanID)
	if err != nil {
		h.t.Fatal(err)
	}
	return traceparent, parentSpanID
}

func TestTraceContextFlowsFromTriggerToTaskSpans(t *testing.T) {
	const task = "itest-app-trace"
	h := newHarness(t)
	h.pipeline("trace", spec(stage(task, "")))

	runID := h.triggerOverHTTP("trace", http.Header{"Traceparent": {callerTraceparent}})
	runTP, parentSpan := h.runTrace(runID)
	if tracing.TraceID(runTP) != callerTraceID || parentSpan != callerSpanID || tracing.SpanID(runTP) == callerSpanID {
		t.Fatalf("run traceparent = %q, parent span = %q; want the caller's trace, a new span id and the caller's span as parent", runTP, parentSpan)
	}

	h.tick()
	w := h.register(1, task)
	polled := h.pollOverHTTP(w)
	if len(polled) != 1 {
		t.Fatalf("poll returned %d tasks, want 1", len(polled))
	}
	delivery := polled[0].Traceparent
	if tracing.TraceID(delivery) != callerTraceID || tracing.SpanID(delivery) == tracing.SpanID(runTP) || tracing.SpanID(delivery) == callerSpanID {
		t.Fatalf("delivery traceparent = %q; want the caller's trace and a span id of its own", delivery)
	}

	if err := h.queue.Complete(h.ctx, w, polled[0].ID, succeed(`{}`)); err != nil {
		t.Fatal(err)
	}
	h.tick()

	taskSpans, stageSpans, runSpans := h.spans.named("task "+task), h.spans.named("stage "+task), h.spans.named("run trace")
	if len(taskSpans) != 1 || len(stageSpans) != 1 || len(runSpans) != 1 {
		t.Fatalf("spans = %d task, %d stage, %d run; want one of each", len(taskSpans), len(stageSpans), len(runSpans))
	}
	taskSpan, stageSpan, runSpan := taskSpans[0], stageSpans[0], runSpans[0]
	if taskSpan.Traceparent != delivery {
		t.Errorf("task span context = %q, want the delivery's %q", taskSpan.Traceparent, delivery)
	}
	if taskSpan.ParentSpanID != tracing.SpanID(stageSpan.Traceparent) || stageSpan.ParentSpanID != tracing.SpanID(runSpan.Traceparent) {
		t.Errorf("parents: task -> %s (stage is %s), stage -> %s (run is %s)", taskSpan.ParentSpanID, tracing.SpanID(stageSpan.Traceparent), stageSpan.ParentSpanID, tracing.SpanID(runSpan.Traceparent))
	}
	if runSpan.Traceparent != runTP || runSpan.ParentSpanID != callerSpanID {
		t.Errorf("run span = %q with parent %q, want the stored run context and the caller as parent", runSpan.Traceparent, runSpan.ParentSpanID)
	}
	if taskSpan.Attributes["cello.run.id"] != runID || taskSpan.Attributes["cello.task.state"] != workers.StateSucceeded {
		t.Errorf("task span attributes = %v", taskSpan.Attributes)
	}
}

func TestRetriedRunGetsANewRunSpan(t *testing.T) {
	const task = "itest-app-trace-retry"
	h := newHarness(t)
	h.pipeline("retry", spec(stage(task, "")))
	runID := h.triggerOverHTTP("retry", nil)
	runTP, _ := h.runTrace(runID)
	if runTP == "" {
		t.Fatal("a trigger without a traceparent header stored no trace context")
	}

	h.tick()
	h.work(task, 1, func(workers.Task) workers.Result {
		return workers.Result{State: workers.StateFailed, ErrorMessage: "boom", NonRetryable: true}
	})
	h.tick()
	if rec := h.post("/v1/runs/" + runID + "/retry"); rec.Code != http.StatusOK {
		t.Fatalf("retry = %d %s", rec.Code, rec.Body)
	}
	retriedTP, _ := h.runTrace(runID)
	if retriedTP == runTP || tracing.TraceID(retriedTP) != tracing.TraceID(runTP) {
		t.Fatalf("retried traceparent = %q, was %q; want the same trace and a new span id", retriedTP, runTP)
	}

	h.work(task, 1, func(workers.Task) workers.Result { return succeed(`{}`) })
	h.tick()

	runSpans := h.spans.named("run retry")
	if len(runSpans) != 2 || runSpans[0].Traceparent != runTP || runSpans[1].Traceparent != retriedTP {
		t.Fatalf("run spans = %+v, want the first and the retried run context", runSpans)
	}
	if runSpans[0].Error == "" || runSpans[1].Error != "" {
		t.Errorf("run span errors = %q then %q, want the first failed and the second not", runSpans[0].Error, runSpans[1].Error)
	}
	taskSpans := h.spans.named("task " + task)
	if len(taskSpans) != 2 || taskSpans[1].ParentSpanID == taskSpans[0].ParentSpanID {
		t.Errorf("task spans = %d; want two with different stage parents (the retry has a new stage span)", len(taskSpans))
	}
}

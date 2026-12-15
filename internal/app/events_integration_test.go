//go:build integration

package app

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/cellodotdev/cello/internal/pipelines"
	"github.com/cellodotdev/cello/internal/workers"
)

// events returns the history of the run.
func (h *harness) events(runID string) []pipelines.StoredEvent {
	h.t.Helper()
	events, more, err := h.runs.ListEvents(h.ctx, runID, 0, 500)
	if err != nil || more {
		h.t.Fatalf("ListEvents = %d events, more %v, err %v", len(events), more, err)
	}
	return events
}

func eventTypes(events []pipelines.StoredEvent) []string {
	types := make([]string, len(events))
	for i, e := range events {
		types[i] = e.Type
	}
	return types
}

func (h *harness) eventDetail(e pipelines.StoredEvent) map[string]any {
	h.t.Helper()
	var detail map[string]any
	if err := json.Unmarshal(e.Detail, &detail); err != nil {
		h.t.Fatalf("detail %s of %s: %v", e.Detail, e.Type, err)
	}
	return detail
}

func TestRunEventsOfASuccessfulRun(t *testing.T) {
	h := newHarness(t)
	h.pipeline("events", spec(stage("itest-app-events", "")))
	run := h.trigger("events", `{"secret":"input"}`)
	h.tick()
	h.work("itest-app-events", 1, func(workers.Task) workers.Result { return succeed(`{"secret":"output"}`) })
	h.tick()

	events := h.events(run.ID)
	if want := []string{pipelines.EventRunStarted, pipelines.EventStageQueued, pipelines.EventTaskAssigned, pipelines.EventRunFinished}; !slices.Equal(eventTypes(events), want) {
		t.Fatalf("event types = %v, want %v", eventTypes(events), want)
	}
	for i := 1; i < len(events); i++ {
		if events[i].Seq <= events[i-1].Seq {
			t.Errorf("seq %d follows %d", events[i].Seq, events[i-1].Seq)
		}
	}
	if d := h.eventDetail(events[0]); d["trigger"] != "api" {
		t.Errorf("run_started detail = %v", d)
	}
	if d := h.eventDetail(events[1]); d["stage"] != "itest-app-events" || d["stage_index"] != float64(0) || d["tasks"] != float64(1) {
		t.Errorf("stage_queued detail = %v", d)
	}
	d := h.eventDetail(events[2])
	if d["attempt"] != float64(1) || d["stage"] != "itest-app-events" || d["worker_id"] == "" || d["task_id"] == "" {
		t.Errorf("task_assigned detail = %v", d)
	}
	if d := h.eventDetail(events[3]); d["state"] != pipelines.RunSucceeded || d["failed_tasks"] != float64(0) {
		t.Errorf("run_finished detail = %v", d)
	}
	for _, e := range events {
		for _, leak := range []string{"secret", "input", "output"} {
			if strings.Contains(string(e.Detail), leak) {
				t.Errorf("event %s detail %s mentions %q: details must not carry payloads", e.Type, e.Detail, leak)
			}
		}
	}
}

func TestRunEventsOfAFailedTask(t *testing.T) {
	h := newHarness(t)
	h.pipeline("fails", spec(stage("itest-app-events-fail", "")))
	run := h.trigger("fails", "null")
	h.tick()
	h.work("itest-app-events-fail", 1, func(workers.Task) workers.Result {
		return workers.Result{State: workers.StateFailed, ErrorMessage: "boom"}
	})
	h.tick()

	events := h.events(run.ID)
	if want := []string{pipelines.EventRunStarted, pipelines.EventStageQueued, pipelines.EventTaskAssigned, pipelines.EventTaskFailed, pipelines.EventRunFinished}; !slices.Equal(eventTypes(events), want) {
		t.Fatalf("event types = %v, want %v", eventTypes(events), want)
	}
	d := h.eventDetail(events[3])
	if d["error"] != "boom" {
		t.Errorf("task_failed detail = %v, want error boom", d)
	}
	for _, key := range []string{"input", "output"} {
		if _, ok := d[key]; ok {
			t.Errorf("task_failed detail has the key %q", key)
		}
	}
	if d := h.eventDetail(events[4]); d["state"] != pipelines.RunFailed || d["error"] != "stage itest-app-events-fail: boom" || d["failed_tasks"] != float64(1) {
		t.Errorf("run_finished detail = %v", d)
	}
}

func TestRunEventsOfARetriedTask(t *testing.T) {
	h := newHarness(t)
	h.pipeline("retries", spec(stage("itest-app-events-retry", `"retry":{"maxAttempts":2}`)))
	run := h.trigger("retries", "null")
	h.tick()
	w := h.register(1, "itest-app-events-retry")
	first := h.claim(w)
	if len(first) != 1 {
		t.Fatalf("claim = %+v", first)
	}
	if err := h.queue.Complete(h.ctx, w, first[0].ID, workers.Result{State: workers.StateFailed, ErrorMessage: "flaky"}); err != nil {
		t.Fatal(err)
	}
	if again := h.claim(w); len(again) != 1 {
		t.Fatalf("second claim = %+v", again)
	}

	events := h.events(run.ID)
	if want := []string{pipelines.EventRunStarted, pipelines.EventStageQueued, pipelines.EventTaskAssigned, pipelines.EventTaskRetried, pipelines.EventTaskAssigned}; !slices.Equal(eventTypes(events), want) {
		t.Fatalf("event types = %v, want %v", eventTypes(events), want)
	}
	if d := h.eventDetail(events[3]); d["error"] != "flaky" || d["attempt"] != float64(1) {
		t.Errorf("task_retried detail = %v", d)
	}
	if d := h.eventDetail(events[4]); d["attempt"] != float64(2) {
		t.Errorf("second task_assigned detail = %v, want attempt 2", d)
	}
}

func TestRunEventsOfAReleasedTask(t *testing.T) {
	h := newHarness(t)
	h.pipeline("released", spec(stage("itest-app-events-release", "")))
	run := h.trigger("released", "null")
	h.tick()
	w := h.register(1, "itest-app-events-release")
	if claimed := h.claim(w); len(claimed) != 1 {
		t.Fatalf("claim = %+v", claimed)
	}
	if err := h.queue.Deregister(h.ctx, w); err != nil {
		t.Fatal(err)
	}

	events := h.events(run.ID)
	if want := []string{pipelines.EventRunStarted, pipelines.EventStageQueued, pipelines.EventTaskAssigned, pipelines.EventTaskReleased}; !slices.Equal(eventTypes(events), want) {
		t.Fatalf("event types = %v, want %v", eventTypes(events), want)
	}
	if d := h.eventDetail(events[3]); d["reason"] != "deregistered" || d["state"] != workers.StateQueued || d["attempt"] != float64(1) {
		t.Errorf("task_released detail = %v", d)
	}
}

func TestRunEventsOfAnEmptyStageAreWrittenOnce(t *testing.T) {
	h := newHarness(t)
	h.pipeline("emptyevents", spec(stage("itest-app-events-load", ""), stage("itest-app-events-each", `"fanOut":"PerItem"`), stage("itest-app-events-report", "")))
	run := h.trigger("emptyevents", "null")
	h.tick()
	h.work("itest-app-events-load", 1, func(workers.Task) workers.Result { return succeed(`[]`) })
	h.tick()
	h.tick()

	var empty int
	for _, e := range h.events(run.ID) {
		d := h.eventDetail(e)
		if e.Type == pipelines.EventStageQueued && d["stage_index"] == float64(1) {
			empty++
			if d["tasks"] != float64(0) || d["stage"] != "itest-app-events-each" {
				t.Errorf("empty stage_queued detail = %v", d)
			}
		}
	}
	if empty != 1 {
		t.Fatalf("%d stage_queued events for the empty stage, want exactly one (types %v)", empty, eventTypes(h.events(run.ID)))
	}
}

func TestRunEventsOfCancelAndRetry(t *testing.T) {
	h := newHarness(t)
	h.pipeline("cancelretry", spec(stage("itest-app-events-cr", "")))

	cancelled := h.trigger("cancelretry", "null")
	h.tick()
	if rec := h.post("/v1/runs/" + cancelled.ID + "/cancel"); rec.Code != http.StatusOK {
		t.Fatalf("cancel = %d %s", rec.Code, rec.Body)
	}
	events := h.events(cancelled.ID)
	if last := events[len(events)-1]; last.Type != pipelines.EventRunFinished || h.eventDetail(last)["state"] != pipelines.RunCancelled {
		t.Fatalf("last event of the cancelled run = %+v, want run_finished cancelled", last)
	}

	failed := h.trigger("cancelretry", "null")
	h.tick()
	h.work("itest-app-events-cr", 1, func(workers.Task) workers.Result {
		return workers.Result{State: workers.StateFailed, ErrorMessage: "boom", NonRetryable: true}
	})
	h.tick()
	if rec := h.post("/v1/runs/" + failed.ID + "/retry"); rec.Code != http.StatusOK {
		t.Fatalf("retry = %d %s", rec.Code, rec.Body)
	}
	types := eventTypes(h.events(failed.ID))
	if len(types) < 2 || types[len(types)-2] != pipelines.EventRunFinished || types[len(types)-1] != pipelines.EventRunRetried {
		t.Fatalf("event types after the retry = %v, want run_finished then run_retried at the end", types)
	}
}

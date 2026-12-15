//go:build integration

package app

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/cellodotdev/cello/internal/pipelines"
	"github.com/cellodotdev/cello/internal/platform/authn"
	"github.com/cellodotdev/cello/internal/platform/logx"
)

// syncBuffer is a bytes.Buffer that handlers on other goroutines may write to.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestPayloadsStayOutOfLogsAndMetrics runs a pipeline whose run input and worker error carry a sentinel and
// checks that the sentinel reaches the API, the sanctioned path, and nothing else the process emits (ADR-0016).
func TestPayloadsStayOutOfLogsAndMetrics(t *testing.T) {
	random := make([]byte, 8)
	if _, err := rand.Read(random); err != nil {
		t.Fatal(err)
	}
	sentinel := "sentinel-" + hex.EncodeToString(random)

	var logs syncBuffer
	registry := prometheus.NewRegistry()
	h := newHarnessWith(t, harnessOptions{
		log:      slog.New(logx.NewHandler(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))),
		registry: registry,
	})
	const stageName = "itest-app-leak"
	h.pipeline("itest-app-leak", spec(stage(stageName, "")))

	serve := func(method, path, body string, want int) []byte {
		t.Helper()
		req := httptest.NewRequestWithContext(authn.WithPrincipal(h.ctx, harnessPrincipal), method, path, strings.NewReader(body))
		rec := httptest.NewRecorder()
		h.handler.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("%s %s = %d, want %d; body %s", method, path, rec.Code, want, rec.Body)
		}
		return rec.Body.Bytes()
	}

	var run struct{ ID string }
	if err := json.Unmarshal(serve(http.MethodPost, "/v1/pipelines/"+itestNamespace+"/itest-app-leak/runs", `{"input":{"email":"`+sentinel+`"}}`, http.StatusCreated), &run); err != nil {
		t.Fatal(err)
	}
	h.tick()

	workerID := h.register(1, stageName)
	var polled struct{ Tasks []struct{ ID string } }
	if err := json.Unmarshal(serve(http.MethodPost, "/v1/workers/"+workerID+"/poll", "", http.StatusOK), &polled); err != nil || len(polled.Tasks) != 1 {
		t.Fatalf("poll = %+v, %v; want the task of the run", polled, err)
	}
	serve(http.MethodPost, "/v1/workers/"+workerID+"/tasks/"+polled.Tasks[0].ID+"/result",
		`{"status":"failed","error":{"message":"cannot parse `+sentinel+`"},"retryable":false}`, http.StatusNoContent)
	for range 5 {
		if h.run(run.ID).State == pipelines.RunFailed {
			break
		}
		h.tick()
	}
	if state := h.run(run.ID).State; state != pipelines.RunFailed {
		t.Fatalf("run state = %s, want failed", state)
	}

	// The API is the sanctioned path for the worker's error text.
	for _, path := range []string{"/v1/runs/" + run.ID, "/v1/runs/" + run.ID + "/tasks"} {
		if body := serve(http.MethodGet, path, "", http.StatusOK); !strings.Contains(string(body), sentinel) {
			t.Errorf("GET %s does not show the worker's error: %s", path, body)
		}
	}

	if err := h.metrics.Pipelines.Refresh(h.ctx, h.runs); err != nil {
		t.Fatal(err)
	}
	if err := h.metrics.Workers.Refresh(h.ctx, h.queue); err != nil {
		t.Fatal(err)
	}

	got := logs.String()
	for _, msg := range []string{"task reported", "run failed", "http request"} {
		if !strings.Contains(got, `"msg":"`+msg+`"`) {
			t.Errorf("the log has no %q line, so the check proves nothing: %s", msg, got)
		}
	}
	if strings.Contains(got, sentinel) {
		t.Errorf("the log carries the payload sentinel: %s", got)
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if strings.Contains(label.GetValue(), sentinel) {
					t.Errorf("metric %s has the sentinel in label %s=%q", family.GetName(), label.GetName(), label.GetValue())
				}
			}
		}
	}
	if spans := h.spans.named("run itest-app-leak"); len(spans) == 0 {
		t.Error("no run span was recorded, so the span check proves nothing")
	}
	h.spans.mu.Lock()
	defer h.spans.mu.Unlock()
	for _, s := range h.spans.spans {
		if strings.Contains(s.Error, sentinel) {
			t.Errorf("span %q carries the sentinel in its error: %q", s.Name, s.Error)
		}
		for key, value := range s.Attributes {
			if strings.Contains(fmt.Sprint(value), sentinel) {
				t.Errorf("span %q carries the sentinel in attribute %s", s.Name, key)
			}
		}
	}
}

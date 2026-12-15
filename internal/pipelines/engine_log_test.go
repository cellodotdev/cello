package pipelines

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/cellodotdev/cello/internal/platform/logx"
)

var snakeCase = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

func TestEngineLogLinesAreSnakeCaseAndCorrelated(t *testing.T) {
	scheduled := time.Date(2026, 12, 5, 12, 3, 0, 0, time.UTC)
	spec := json.RawMessage(`{"schedule":"*/3 * * * *","stages":[]}`)
	runs := &fakeRuns{
		due:     []Pipeline{{ID: "p1", Namespace: "ns", Name: "started", Spec: spec, NextRunAt: &scheduled}},
		startID: "r0",
		running: []Run{
			{ID: "r1", Namespace: "ns", Name: "queues", Stages: discoveryStages},
			{ID: "r2", Namespace: "ns", Name: "succeeds", Stages: discoveryStages, StageIndex: 1},
			{ID: "r3", Namespace: "ns", Name: "fails", Stages: discoveryStages, StageIndex: 1},
		},
	}
	queue := &fakeQueue{tasks: map[string][]testTask{
		"r2/1": {succeeded(`[]`)},
		"r3/1": {{Failed: true, ErrorMessage: "boom"}},
	}}
	var buf bytes.Buffer
	e := NewEngine(EngineConfig{Runs: runs, Queue: queue, InlineLimit: 1 << 20, Interval: time.Second, Now: func() time.Time { return scheduled },
		Log: slog.New(logx.NewHandler(slog.NewJSONHandler(&buf, nil)))})
	e.Tick(t.Context())

	byMsg := map[string]map[string]any{}
	for _, raw := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		var line map[string]any
		if err := json.Unmarshal([]byte(raw), &line); err != nil {
			t.Fatalf("log line %q: %v", raw, err)
		}
		for key := range line {
			if !snakeCase.MatchString(key) {
				t.Errorf("log key %q of %q is not snake_case", key, line["msg"])
			}
		}
		byMsg[line["msg"].(string)] = line
	}

	want := map[string]map[string]any{
		"run started":   {"run_id": "r0", "namespace": "ns", "pipeline": "started", "scheduled_at": "2026-12-05T12:03:00Z"},
		"stage queued":  {"run_id": "r1", "namespace": "ns", "pipeline": "queues", "stage": "fetch-products", "tasks": float64(1)},
		"run succeeded": {"run_id": "r2", "namespace": "ns", "pipeline": "succeeds"},
		"run failed":    {"run_id": "r3", "namespace": "ns", "pipeline": "fails", "error": "stage extract-prices: a task failed"},
	}
	for msg, fields := range want {
		line, ok := byMsg[msg]
		if !ok {
			t.Errorf("no %q line; got %v", msg, byMsg)
			continue
		}
		for k, v := range fields {
			if line[k] != v {
				t.Errorf("%q: %s = %v, want %v", msg, k, line[k], v)
			}
		}
		if _, ok := line["run"]; ok {
			t.Errorf("%q still has the old key \"run\"", msg)
		}
	}
}

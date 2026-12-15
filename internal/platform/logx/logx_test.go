package logx

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

func logLine(t *testing.T, buf *bytes.Buffer) map[string]any {
	t.Helper()
	var line map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(buf.String())), &line); err != nil {
		t.Fatalf("log output %q is not one JSON object: %v", buf, err)
	}
	buf.Reset()
	return line
}

func TestHandlerAddsContextFields(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(NewHandler(slog.NewJSONHandler(&buf, nil)))

	ctx := With(t.Context(), KeyRunID, "r1", KeyNamespace, "ns")
	log.InfoContext(ctx, "hello", "extra", 1)
	line := logLine(t, &buf)

	if line[KeyRunID] != "r1" || line[KeyNamespace] != "ns" || line["extra"] != float64(1) {
		t.Errorf("line = %v, want run_id, namespace and the call's own attribute", line)
	}

	log.With("component", "x").InfoContext(ctx, "again")
	if line := logLine(t, &buf); line["component"] != "x" || line[KeyRunID] != "r1" {
		t.Errorf("line from a derived logger = %v, want its attributes and the context's", line)
	}
}

func TestWithDoesNotLeakIntoParent(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(NewHandler(slog.NewJSONHandler(&buf, nil)))

	parent := With(t.Context(), KeyRunID, "r1")
	child := With(parent, KeyTaskID, "t1")
	sibling := With(parent, KeyTaskID, "t2")

	log.InfoContext(parent, "parent")
	if line := logLine(t, &buf); line[KeyTaskID] != nil {
		t.Errorf("parent line has task_id %v, want none", line[KeyTaskID])
	}
	log.InfoContext(child, "child")
	if line := logLine(t, &buf); line[KeyTaskID] != "t1" || line[KeyRunID] != "r1" {
		t.Errorf("child line = %v, want task_id t1 and run_id r1", line)
	}
	log.InfoContext(sibling, "sibling")
	if line := logLine(t, &buf); line[KeyTaskID] != "t2" {
		t.Errorf("sibling line task_id = %v, want t2", line[KeyTaskID])
	}
}

func TestWithReplacesAKeyThatIsAlreadySet(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(NewHandler(slog.NewJSONHandler(&buf, nil)))

	ctx := With(With(t.Context(), KeyWorkerID, "w1"), KeyWorkerID, "w2")
	log.InfoContext(ctx, "x")

	if got := strings.Count(buf.String(), `"`+KeyWorkerID+`"`); got != 1 {
		t.Errorf("line %s has worker_id %d times, want once", buf.String(), got)
	}
	if line := logLine(t, &buf); line[KeyWorkerID] != "w2" {
		t.Errorf("worker_id = %v, want w2", line[KeyWorkerID])
	}
}

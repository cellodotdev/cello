package pipelines

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"
)

// refusedConnection is what the engine sees while Postgres is stopped.
func refusedConnection() error {
	return fmt.Errorf("pipelines: due pipelines: %w", &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED})
}

func logLines(buf *bytes.Buffer, substr string) int {
	n := 0
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if strings.Contains(line, substr) {
			n++
		}
	}
	return n
}

func TestEngineBacksOffWhileTheDatabaseIsDown(t *testing.T) {
	var buf bytes.Buffer
	runs := &fakeRuns{dueErr: refusedConnection(), running: []Run{{ID: "r1", Namespace: "ns", Name: "p", Stages: discoveryStages}}}
	e := NewEngine(EngineConfig{Runs: runs, Queue: &fakeQueue{}, Interval: time.Second, Now: time.Now, Log: slog.New(slog.NewJSONHandler(&buf, nil))})

	for range 3 {
		e.Tick(t.Context())
	}
	if got := logLines(&buf, "engine pass failed; backing off"); got != 3 {
		t.Errorf("%d backoff lines for 3 failed passes, want 3\n%s", got, &buf)
	}
	if lines := strings.Count(strings.TrimSpace(buf.String()), "\n") + 1; lines != 3 {
		t.Errorf("%d log lines for 3 failed passes, want exactly the 3 backoff lines\n%s", lines, &buf)
	}
	if runs.runningCalls != 0 {
		t.Errorf("RunningRuns was called %d times in a pass that met an unreachable database, want 0", runs.runningCalls)
	}
	if e.failures != 3 {
		t.Errorf("failures = %d, want 3", e.failures)
	}
	// Failure 3 waits interval × 4, spread by ±20%.
	if d := e.nextDelay(); d < 3200*time.Millisecond || d > 4800*time.Millisecond {
		t.Errorf("nextDelay() = %v, want 4s ± 20%%", d)
	}

	buf.Reset()
	runs.dueErr = nil
	e.Tick(t.Context())
	if got := logLines(&buf, "engine recovered"); got != 1 {
		t.Errorf("%d recovery lines, want 1\n%s", got, &buf)
	}
	if d := e.nextDelay(); d != time.Second {
		t.Errorf("nextDelay() after recovery = %v, want the interval", d)
	}
}

func TestEngineDelayIsCapped(t *testing.T) {
	runs := &fakeRuns{dueErr: refusedConnection()}
	e := NewEngine(EngineConfig{Runs: runs, Queue: &fakeQueue{}, Interval: time.Second, Now: time.Now, Log: slog.New(slog.DiscardHandler)})
	for range 12 {
		e.Tick(t.Context())
	}
	if d := e.nextDelay(); d < 24*time.Second || d > 36*time.Second {
		t.Errorf("nextDelay() after 12 failures = %v, want 30s ± 20%%", d)
	}
}

func TestEngineStillLogsOtherErrorsPerCall(t *testing.T) {
	var buf bytes.Buffer
	runs := &fakeRuns{dueErr: errors.New("syntax error")}
	e := NewEngine(EngineConfig{Runs: runs, Queue: &fakeQueue{}, Interval: time.Second, Now: time.Now, Log: slog.New(slog.NewJSONHandler(&buf, nil))})
	e.Tick(t.Context())
	e.Tick(t.Context())
	if got := logLines(&buf, "list due pipelines failed"); got != 2 {
		t.Errorf("%d error lines, want 2\n%s", got, &buf)
	}
	if e.failures != 0 || e.nextDelay() != time.Second {
		t.Errorf("a statement error backed the engine off: failures %d, delay %v", e.failures, e.nextDelay())
	}
	if runs.runningCalls != 2 {
		t.Errorf("RunningRuns was called %d times, want 2: the pass goes on after a statement error", runs.runningCalls)
	}
}

package database

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/cellodotdev/cello/internal/platform/backoff"
)

var errRefused = errors.New("refused")

type flakyPinger struct {
	failures int
	calls    int
	onCall   func(calls int)
}

func (f *flakyPinger) PingContext(context.Context) error {
	f.calls++
	if f.onCall != nil {
		f.onCall(f.calls)
	}
	if f.calls <= f.failures {
		return errRefused
	}
	return nil
}

func fastWait(timeout time.Duration) Wait {
	return Wait{Timeout: timeout, Backoff: backoff.Policy{Base: time.Millisecond, Max: 5 * time.Millisecond}}
}

func jsonLog(buf *bytes.Buffer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(buf, nil))
}

func TestAwaitReachableRetriesUntilAPingSucceeds(t *testing.T) {
	var buf bytes.Buffer
	db := &flakyPinger{failures: 3}

	if err := AwaitReachable(t.Context(), db, fastWait(5*time.Second), jsonLog(&buf)); err != nil {
		t.Fatalf("AwaitReachable: %v", err)
	}
	if db.calls != 4 {
		t.Errorf("pings = %d, want 4", db.calls)
	}
	if n := strings.Count(buf.String(), `"level":"WARN"`); n != 3 {
		t.Errorf("warn lines = %d, want 3:\n%s", n, buf.String())
	}
	if !strings.Contains(buf.String(), `"msg":"database reachable"`) || !strings.Contains(buf.String(), `"attempts":4`) {
		t.Errorf("log lacks the reachable line with attempts=4:\n%s", buf.String())
	}
}

func TestAwaitReachableGivesUpAfterTheTimeout(t *testing.T) {
	db := &flakyPinger{failures: 1 << 30}

	err := AwaitReachable(t.Context(), db, fastWait(50*time.Millisecond), slog.New(slog.DiscardHandler))

	if err == nil {
		t.Fatal("AwaitReachable returned nil")
	}
	for _, want := range []string{"database: ping:", "no connection within 50ms"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q lacks %q", err, want)
		}
	}
	if !errors.Is(err, errRefused) {
		t.Errorf("error %v does not wrap the last ping error", err)
	}
}

func TestAwaitReachableStopsWhenTheContextIsCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	db := &flakyPinger{failures: 1 << 30, onCall: func(int) { cancel() }}

	err := AwaitReachable(ctx, db, fastWait(time.Minute), slog.New(slog.DiscardHandler))

	if !errors.Is(err, context.Canceled) {
		t.Errorf("error = %v, want context.Canceled", err)
	}
}

func TestAwaitReachableIsSilentWhenTheFirstPingSucceeds(t *testing.T) {
	var buf bytes.Buffer

	if err := AwaitReachable(t.Context(), &flakyPinger{}, fastWait(time.Second), jsonLog(&buf)); err != nil {
		t.Fatalf("AwaitReachable: %v", err)
	}
	if buf.Len() != 0 {
		t.Errorf("log = %s, want none", buf.String())
	}
}

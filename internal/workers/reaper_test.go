package workers

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"
)

// fakeSweeper records the calls of one sweep. pruneBatches are the counts PruneTasks returns, one per call.
type fakeSweeper struct {
	downErr                    error // every step fails with it: the database is down
	expired, cancelled, claims int
	timedOut                   int
	pruneBatches               []int64
	pruneCutoffs               []time.Time
	pruneLimits                []int
}

func (f *fakeSweeper) ExpireWorkers(context.Context, time.Duration) (int64, error) {
	f.expired++
	return 0, f.downErr
}

func (f *fakeSweeper) CancelFinishedRunTasks(context.Context) (int64, error) {
	f.cancelled++
	return 0, f.downErr
}

func (f *fakeSweeper) TimeOutTasks(context.Context) (int, error) {
	f.timedOut++
	return 0, f.downErr
}

func (f *fakeSweeper) PruneClaims(context.Context) (int64, error) {
	f.claims++
	return 0, f.downErr
}

func (f *fakeSweeper) PruneTasks(_ context.Context, cutoff time.Time, limit int) (int64, error) {
	f.pruneCutoffs = append(f.pruneCutoffs, cutoff)
	f.pruneLimits = append(f.pruneLimits, limit)
	if len(f.pruneBatches) == 0 {
		return 0, nil
	}
	n := f.pruneBatches[0]
	f.pruneBatches = f.pruneBatches[1:]
	return n, nil
}

func TestSweepRunsEveryMaintenanceStep(t *testing.T) {
	f := &fakeSweeper{}
	r := NewReaper(f, Timing{WorkerTimeout: time.Minute}, 0, 10, time.Now, slog.New(slog.DiscardHandler))
	r.sweep(t.Context())

	if f.expired != 1 || f.cancelled != 1 || f.timedOut != 1 || f.claims != 1 {
		t.Fatalf("calls = %+v, want one of each", f)
	}
	if len(f.pruneCutoffs) != 0 {
		t.Fatalf("PruneTasks called %d times with retention 0, want never", len(f.pruneCutoffs))
	}
}

func TestSweepPrunesBareTasksInBatches(t *testing.T) {
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	f := &fakeSweeper{pruneBatches: []int64{10, 10, 3}}
	r := NewReaper(f, Timing{WorkerTimeout: time.Minute}, 24*time.Hour, 10, func() time.Time { return now }, slog.New(slog.DiscardHandler))
	r.sweep(t.Context())

	if len(f.pruneCutoffs) != 3 || f.pruneLimits[0] != 10 {
		t.Fatalf("PruneTasks calls = %d with limits %v, want 3 batches of 10", len(f.pruneCutoffs), f.pruneLimits)
	}
	if want := now.Add(-24 * time.Hour); !f.pruneCutoffs[0].Equal(want) {
		t.Fatalf("cutoff = %v, want %v", f.pruneCutoffs[0], want)
	}
}

func TestSweepSkipsExpiryDuringTheGrace(t *testing.T) {
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	f := &fakeSweeper{}
	r := NewReaper(f, Timing{WorkerTimeout: time.Minute}, 0, 10, func() time.Time { return now }, slog.New(slog.DiscardHandler))
	r.graceUntil = now.Add(time.Second)
	r.sweep(t.Context())
	if f.expired != 0 || f.timedOut != 0 {
		t.Errorf("ExpireWorkers %d, TimeOutTasks %d during the grace, want neither", f.expired, f.timedOut)
	}
	if f.claims != 1 || f.cancelled != 1 {
		t.Errorf("PruneClaims %d, CancelFinishedRunTasks %d during the grace, want the other steps to run", f.claims, f.cancelled)
	}

	now = now.Add(time.Second)
	r.sweep(t.Context())
	if f.expired != 1 || f.timedOut != 1 {
		t.Errorf("ExpireWorkers %d, TimeOutTasks %d after the grace, want one each", f.expired, f.timedOut)
	}
}

func TestSweepLogsAnOutageOnceAndGracesTheRecovery(t *testing.T) {
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	var buf bytes.Buffer
	f := &fakeSweeper{downErr: fmt.Errorf("workers: expire: %w", &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED})}
	r := NewReaper(f, Timing{WorkerTimeout: 30 * time.Second, SweepInterval: 5 * time.Second}, 0, 10, func() time.Time { return now },
		slog.New(slog.NewJSONHandler(&buf, nil)))

	r.sweep(t.Context())
	r.sweep(t.Context())
	if lines := strings.Count(strings.TrimSpace(buf.String()), "\n") + 1; lines != 2 || strings.Count(buf.String(), "sweep failed; backing off") != 2 {
		t.Errorf("want one backoff line per failed sweep and nothing else, got\n%s", &buf)
	}
	// The first sweep fails at ExpireWorkers; the second is in the grace the failure starts and fails at PruneClaims.
	if f.expired != 1 || f.timedOut != 0 || f.claims != 1 || f.cancelled != 0 {
		t.Errorf("steps ran after the failing one: ExpireWorkers %d, TimeOutTasks %d, PruneClaims %d, CancelFinishedRunTasks %d", f.expired, f.timedOut, f.claims, f.cancelled)
	}
	if d := r.nextDelay(); d < 8*time.Second || d > 12*time.Second {
		t.Errorf("nextDelay() after 2 failures = %v, want 10s ± 20%%", d)
	}

	buf.Reset()
	f.downErr = nil
	expiredBefore := f.expired
	r.sweep(t.Context())
	if f.expired != expiredBefore {
		t.Errorf("the sweep that found the database again expired workers; they get a full WorkerTimeout first")
	}
	if !strings.Contains(buf.String(), "sweep recovered") {
		t.Errorf("no recovery line\n%s", &buf)
	}
	if want := now.Add(30 * time.Second); !r.graceUntil.Equal(want) {
		t.Errorf("graceUntil = %v, want %v: the workers' grace restarts when the database returns", r.graceUntil, want)
	}
	if r.nextDelay() != 5*time.Second {
		t.Errorf("nextDelay() after recovery = %v, want the sweep interval", r.nextDelay())
	}
}

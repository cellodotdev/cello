package workers

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/cellodotdev/cello/internal/platform/backoff"
	"github.com/cellodotdev/cello/internal/platform/database"
)

const (
	// outageBackoffMax caps the wait between sweeps while the database is unreachable.
	outageBackoffMax = 30 * time.Second
	outageJitter     = 0.2
)

// Sweeper is the periodic maintenance of the task queue.
type Sweeper interface {
	// ExpireWorkers removes workers silent for longer than timeout, releases their tasks and returns how many it removed.
	ExpireWorkers(ctx context.Context, timeout time.Duration) (int64, error)
	// CancelFinishedRunTasks cancels the open tasks of failed and cancelled runs and returns how many it cancelled.
	CancelFinishedRunTasks(ctx context.Context) (int64, error)
	// TimeOutTasks fails or re-queues assigned tasks past their deadline and returns how many it handled.
	TimeOutTasks(ctx context.Context) (int, error)
	// PruneClaims deletes expired rate limit log entries and returns how many it deleted.
	PruneClaims(ctx context.Context) (int64, error)
	// PruneTasks deletes up to limit finished tasks that belong to no run and finished before cutoff,
	// and returns how many it deleted.
	PruneTasks(ctx context.Context, cutoff time.Time, limit int) (int64, error)
}

// Reaper periodically removes silent workers, releases their tasks and cleans up the queue.
// It does not implement NeedLeaderElection, so once leader election is enabled it runs on the leader only.
//
// Workers and tasks only look silent or late when nothing could record their heartbeats and results, so the reaper
// expires workers and times out tasks only after a grace of WorkerTimeout: from the moment it starts (a new leader,
// or a restart after every replica was down) and from the moment the database came back after a failed sweep.
// While the database is unreachable a sweep stops at the first error, logs it once and the next one waits longer.
type Reaper struct {
	sweeper   Sweeper
	timing    Timing
	retention time.Duration
	batch     int
	now       func() time.Time
	log       *slog.Logger

	// Sweep state. Only the reaper's goroutine touches it.
	backoff    backoff.Policy
	failures   int           // consecutive sweeps that met an unreachable database
	retryIn    time.Duration // wait before the next sweep after a failed one
	sweepErr   error         // the unreachable-database error of the current sweep
	graceUntil time.Time     // no worker expires and no task times out before this
}

// NewReaper returns a Reaper that sweeps every timing.SweepInterval. A non-zero retention also deletes
// finished tasks that belong to no run once they are older than retention, batch at a time.
func NewReaper(s Sweeper, timing Timing, retention time.Duration, batch int, now func() time.Time, log *slog.Logger) *Reaper {
	return &Reaper{
		sweeper: s, timing: timing, retention: retention, batch: batch, now: now, log: log,
		backoff: backoff.Policy{Base: timing.SweepInterval, Max: outageBackoffMax, Jitter: outageJitter},
	}
}

// Start sweeps until ctx is done. It is a controller-runtime manager Runnable.
func (r *Reaper) Start(ctx context.Context) error {
	r.graceUntil = r.now().Add(r.timing.WorkerTimeout)
	timer := time.NewTimer(r.timing.SweepInterval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		}
		r.sweep(ctx)
		timer.Reset(r.nextDelay())
	}
}

// nextDelay is the wait after a sweep: the sweep interval, or the backoff while sweeps keep meeting an unreachable database.
func (r *Reaper) nextDelay() time.Duration {
	if r.failures == 0 {
		return r.timing.SweepInterval
	}
	return r.retryIn
}

// sweep runs every sweeper method once. It logs each error separately and never returns them:
// the next sweep repeats whatever failed. An unreachable database ends the sweep at the first step that meets it
// and is logged once (see settle).
func (r *Reaper) sweep(ctx context.Context) {
	r.sweepErr = nil
	if r.failures > 0 {
		// The previous sweep met an unreachable database. Workers could not heartbeat while it was down, so this sweep,
		// which may be the first to reach it again, gives them a full WorkerTimeout before anything expires.
		r.graceUntil = r.now().Add(r.timing.WorkerTimeout)
	}
	if !r.now().Before(r.graceUntil) {
		r.count(ctx, "expire workers", "expired workers", func() (int64, error) {
			return r.sweeper.ExpireWorkers(ctx, r.timing.WorkerTimeout)
		})
		r.count(ctx, "time out tasks", "timed out tasks", func() (int64, error) {
			n, err := r.sweeper.TimeOutTasks(ctx)
			return int64(n), err
		})
	}
	r.count(ctx, "prune claims", "pruned claims", func() (int64, error) {
		return r.sweeper.PruneClaims(ctx)
	})
	if r.retention > 0 {
		r.count(ctx, "prune tasks", "pruned tasks", func() (int64, error) { return r.pruneTasks(ctx) })
	}
	r.count(ctx, "cancel tasks of finished runs", "cancelled tasks of finished runs", func() (int64, error) {
		return r.sweeper.CancelFinishedRunTasks(ctx)
	})
	r.settle(ctx)
}

// settle ends a sweep: it logs the one error line of a failed sweep, or the recovery.
func (r *Reaper) settle(ctx context.Context) {
	if r.sweepErr == nil {
		if r.failures > 0 {
			r.log.InfoContext(ctx, "sweep recovered; worker expiry resumes after grace", "failures", r.failures, "grace_seconds", r.timing.WorkerTimeout.Seconds())
		}
		r.failures = 0
		return
	}
	r.failures++
	r.retryIn = r.backoff.Delay(r.failures, rand.Float64)
	r.log.ErrorContext(ctx, "sweep failed; backing off", "error", r.sweepErr, "failures", r.failures, "retry_in_seconds", r.retryIn.Seconds())
}

// pruneTasks deletes batches of old finished tasks until one comes back short.
func (r *Reaper) pruneTasks(ctx context.Context) (int64, error) {
	cutoff := r.now().Add(-r.retention)
	var total int64
	for {
		n, err := r.sweeper.PruneTasks(ctx, cutoff, r.batch)
		total += n
		if err != nil || n < int64(r.batch) {
			return total, err
		}
	}
}

// count calls f and logs its count at info level, or its error. An unreachable database is recorded in sweepErr
// instead, and no step runs after it.
func (r *Reaper) count(ctx context.Context, op, done string, f func() (int64, error)) {
	if r.sweepErr != nil {
		return
	}
	n, err := f()
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		if database.Unavailable(err) {
			r.sweepErr = err
			return
		}
		r.log.ErrorContext(ctx, op+" failed", "error", err)
		return
	}
	if n > 0 {
		r.log.InfoContext(ctx, done, "count", n)
	}
}

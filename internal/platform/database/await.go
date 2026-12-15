package database

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/cellodotdev/cello/internal/platform/backoff"
)

// Wait bounds AwaitReachable: Timeout is how long it tries, Backoff spaces the attempts.
type Wait struct {
	Timeout time.Duration
	Backoff backoff.Policy
}

// AwaitReachable pings db until a ping succeeds, ctx is cancelled (it returns ctx.Err()) or w.Timeout passes (it
// returns the last ping error, wrapped). Each failed attempt logs one warn line, so an outage writes at most one line
// per backoff period.
func AwaitReachable(ctx context.Context, db Pinger, w Wait, log *slog.Logger) error {
	waitCtx, cancel := context.WithTimeout(ctx, w.Timeout)
	defer cancel()
	for attempt := 1; ; attempt++ {
		err := ping(waitCtx, db)
		if err == nil {
			if attempt > 1 {
				log.InfoContext(ctx, "database reachable", "attempts", attempt)
			}
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if waitCtx.Err() != nil {
			return deadlineError(w.Timeout, err)
		}
		delay := w.Backoff.Delay(attempt, rand.Float64)
		log.WarnContext(ctx, "database unreachable; retrying", "attempt", attempt, "retry_in_seconds", delay.Seconds(), "error", err)
		timer := time.NewTimer(delay)
		select {
		case <-waitCtx.Done():
			timer.Stop()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return deadlineError(w.Timeout, err)
		case <-timer.C:
		}
	}
}

func deadlineError(timeout time.Duration, last error) error {
	return fmt.Errorf("database: await reachable: no connection within %s: %w", timeout, last)
}

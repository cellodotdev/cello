// Command worker is the Go conformance worker: the worker-under-test contract of
// docs/protocol/worker-v1.md ("Conformance suite") on the Go SDK. With CONFORMANCE_FAULT set
// it breaks one rule of the protocol on purpose; the runner's negative suite expects that to fail.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/cellodotdev/cello-sdk-go/worker"
)

func main() {
	os.Exit(run())
}

func run() int {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	fault := os.Getenv("CONFORMANCE_FAULT")
	baseURL, err := installFault(fault, os.Getenv("CELLO_ORCHESTRATOR_URL"), log)
	if err != nil {
		log.Error("conformance worker", "error", err)
		return 2
	}

	signals := []os.Signal{os.Interrupt, syscall.SIGTERM}
	if fault == faultNoDrain {
		signals = signals[:1] // installFault exits on SIGTERM itself
	}
	ctx, stop := signal.NotifyContext(context.Background(), signals...)
	defer stop()

	w, err := worker.New(worker.Options{BaseURL: baseURL, Capacity: 1, Logger: log})
	if err != nil {
		log.Error("conformance worker", "error", err)
		return 2
	}
	w.Handle("echo", func(_ context.Context, t worker.Task) (any, error) {
		return t.Input, nil
	})
	w.Handle("fail", func(context.Context, worker.Task) (any, error) {
		return nil, errors.New("boom")
	})
	w.Handle("fatal", func(context.Context, worker.Task) (any, error) {
		if fault == faultPlainFail {
			return nil, errors.New("fatal")
		}
		return nil, worker.NonRetryable(errors.New("fatal"))
	})
	w.Handle("flaky", func(_ context.Context, t worker.Task) (any, error) {
		if t.Attempt == 1 {
			return nil, &worker.RetryError{Err: errors.New("flaky")}
		}
		return map[string]any{"attempt": t.Attempt}, nil
	})
	w.Handle("sleep", sleepHandler)

	if err := w.Run(ctx); err != nil {
		log.Error("worker stopped", "error", err)
		return 1
	}
	return 0
}

// sleepHandler waits input.seconds and ends at once when its context is cancelled.
func sleepHandler(ctx context.Context, t worker.Task) (any, error) {
	var in struct {
		Seconds float64 `json:"seconds"`
	}
	if err := json.Unmarshal(t.Input, &in); err != nil {
		return nil, worker.NonRetryable(errors.New("sleep: input must be {\"seconds\":<number>}"))
	}
	timer := time.NewTimer(time.Duration(in.Seconds * float64(time.Second)))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		return map[string]any{"slept": in.Seconds}, nil
	}
}

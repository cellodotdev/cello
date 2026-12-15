// Command worker is the worker of the end-to-end tests (make test-e2e). It registers the task named by
// CELLO_TASK_NAME, which the orchestrator sets on every managed pod:
//   - "items" returns the "items" array of its input, to feed a fan-out stage;
//   - any other name runs "work": the input is an array of {"ms": int, "fail": bool}; the handler
//     sleeps the sum of the ms, fails without retry when an item asks for it, and otherwise returns the pod name.
//     An input that is not an array (the input of a scheduled run, or the output of a "work" stage) holds no items.
//     The output is {"pod": <pod name>, "attempt": <delivery attempt>}: a test reads which delivery produced the result
//     the orchestrator accepted.
//
// E2E_ORCHESTRATOR_URL, when set, replaces the orchestrator address (the injected CELLO_ORCHESTRATOR_URL always wins in a
// managed pod), so that a test can route one stage's worker through the fault proxy below.
//
// With the argument "proxy" the binary is that proxy instead: a TCP forwarder that a test cuts for a while (see proxy.go).
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/cellodotdev/cello-sdk-go/worker"
)

type item struct {
	MS   int  `json:"ms"`
	Fail bool `json:"fail"`
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	name := os.Getenv("CELLO_TASK_NAME")
	hostname, _ := os.Hostname()

	if len(os.Args) > 1 && os.Args[1] == "proxy" {
		os.Exit(runProxy(log))
	}

	opts := worker.Options{Logger: log, BaseURL: os.Getenv("E2E_ORCHESTRATOR_URL")}
	if os.Getenv("E2E_SINGLE_TASK") == "true" {
		opts.Lifecycle = worker.SingleTask
	}
	os.Exit(worker.Main(opts, func(w *worker.Worker) {
		if name == "items" {
			w.Handle(name, func(_ context.Context, t worker.Task) (any, error) {
				var in struct {
					Items json.RawMessage `json:"items"`
				}
				if err := json.Unmarshal(t.Input, &in); err != nil {
					return nil, worker.NonRetryable(fmt.Errorf("e2e: decode input: %w", err))
				}
				return in.Items, nil
			})
			return
		}
		w.Handle(name, func(ctx context.Context, t worker.Task) (any, error) {
			var items []item
			if bytes.HasPrefix(bytes.TrimSpace(t.Input), []byte("[")) {
				if err := json.Unmarshal(t.Input, &items); err != nil {
					return nil, worker.NonRetryable(fmt.Errorf("e2e: decode input: %w", err))
				}
			}
			var total time.Duration
			failed := false
			for _, it := range items {
				total += time.Duration(it.MS) * time.Millisecond
				failed = failed || it.Fail
			}
			select {
			case <-time.After(total):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			if failed {
				return nil, worker.NonRetryable(errors.New("e2e: fail requested"))
			}
			return map[string]any{"pod": hostname, "attempt": t.Attempt}, nil
		})
	}))
}

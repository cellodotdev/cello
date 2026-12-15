// Command hello-go is a sample Cello worker built on the Go SDK. It registers with the
// orchestrator as a long-running worker that handles the "extract" task.
package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/cellodotdev/cello-sdk-go/worker"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	hostname, _ := os.Hostname()

	// BaseURL, Name and Lifecycle keep the SDK defaults: CELLO_ORCHESTRATOR_URL, the host name, long-running.
	os.Exit(worker.Main(worker.Options{Capacity: 2, Logger: log}, func(w *worker.Worker) {
		w.Handle("extract", func(_ context.Context, t worker.Task) (any, error) {
			log.Info("task finished", "task", t.Name, "id", t.ID, "attempt", t.Attempt)
			return map[string]any{"lang": "go", "pod": hostname, "input": t.Input}, nil
		})
	}))
}

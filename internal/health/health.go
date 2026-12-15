// Package health serves liveness and readiness probes.
package health

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/cellodotdev/cello/internal/platform/httpx"
)

// Pinger reports whether a dependency is reachable.
type Pinger interface {
	PingContext(ctx context.Context) error
}

// Listener reports whether a Postgres LISTEN connection is established.
type Listener interface {
	Connected() bool
}

// SchemaVersions reports the database's schema version and the newest version this binary knows.
type SchemaVersions interface {
	Versions(ctx context.Context) (current, target int64, err error)
}

// Check is one readiness condition. Probe returns nil when it holds.
type Check struct {
	Name  string
	Probe func(ctx context.Context) error
}

// Database checks that Postgres answers.
func Database(db Pinger) Check {
	return Check{Name: "database", Probe: db.PingContext}
}

// Listening checks that the LISTEN connection of l is up: without it, notifications that wake held polls
// or the run engine are lost until the next fallback tick.
func Listening(name string, l Listener) Check {
	return Check{Name: name, Probe: func(context.Context) error {
		if !l.Connected() {
			return errors.New("not connected")
		}
		return nil
	}}
}

// Schema checks that the database schema is at least as new as this binary expects. A database that is
// newer passes: during a rolling upgrade the pods of the previous version must stay ready after the new
// version migrated the schema (expand/contract).
func Schema(s SchemaVersions) Check {
	return Check{Name: "schema", Probe: func(ctx context.Context) error {
		current, target, err := s.Versions(ctx)
		if err != nil {
			return err
		}
		if current < target {
			return fmt.Errorf("database schema version %d is older than this binary's %d", current, target)
		}
		return nil
	}}
}

const (
	statusOK          = "ok"
	statusUnavailable = "unavailable"
)

type checkResult struct {
	Name   string `json:"name"`
	Status string `json:"status"`
}

type readinessResponse struct {
	Status string        `json:"status"`
	Checks []checkResult `json:"checks"`
}

// readinessTimeout bounds the /readyz checks. It is below the kubelet's smallest probe timeout (1 s; the chart sets
// probes.readiness.timeoutSeconds, default 2), so the handler answers 503 naming the failing check before the kubelet
// gives up on the request.
const readinessTimeout = 800 * time.Millisecond

// Routes registers GET /healthz (liveness: the process runs) and GET /readyz (readiness: every check
// holds) on mux. The checks run concurrently under readinessTimeout. A failing check is logged with its error
// at error level, unless the client cancelled the request; the response names it but not the error.
func Routes(mux *http.ServeMux, checks []Check, log *slog.Logger) {
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": statusOK})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), readinessTimeout)
		defer cancel()
		errs := make([]error, len(checks))
		var wg sync.WaitGroup
		for i, c := range checks {
			wg.Go(func() { errs[i] = c.Probe(ctx) })
		}
		wg.Wait()
		out := readinessResponse{Status: statusOK, Checks: make([]checkResult, 0, len(checks))}
		for i, c := range checks {
			result := checkResult{Name: c.Name, Status: statusOK}
			if err := errs[i]; err != nil {
				if r.Context().Err() != nil {
					log.DebugContext(ctx, "readiness check abandoned", "check", c.Name, "error", err)
				} else {
					log.ErrorContext(ctx, "readiness check failed", "check", c.Name, "error", err)
				}
				result.Status, out.Status = statusUnavailable, statusUnavailable
			}
			out.Checks = append(out.Checks, result)
		}
		status := http.StatusOK
		if out.Status != statusOK {
			status = http.StatusServiceUnavailable
		}
		httpx.WriteJSON(w, status, out)
	})
}

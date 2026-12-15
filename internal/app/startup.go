package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/cellodotdev/cello/internal/health"
	"github.com/cellodotdev/cello/internal/platform/database"
	"github.com/cellodotdev/cello/internal/platform/httpx"
)

const (
	// Attempts to reach Postgres at startup: soon after it comes back, and at least every 10 s, so the orchestrator is
	// ready within about 10 s of the database.
	startupBackoffBase = time.Second
	startupBackoffMax  = 10 * time.Second
	startupJitter      = 0.2
)

// startupProbeGrace is how long awaitDatabase lets in-flight probe requests finish before it closes their connections.
const startupProbeGrace = 500 * time.Millisecond

var errAwaitingDatabase = errors.New("waiting for the first database connection")

// awaitDatabase answers on ln until db answers a ping. /healthz answers 200, so the liveness probe does not restart the
// pod. /readyz answers 503 with the database check unavailable. Every other path answers 503 unavailable with
// Retry-After. It closes ln before it returns.
func awaitDatabase(ctx context.Context, log *slog.Logger, ln net.Listener, limits httpx.ServerLimits, db database.Pinger, wait database.Wait) error {
	mux := http.NewServeMux()
	// The check dials nothing: the retry loop does.
	health.Routes(mux, []health.Check{{Name: "database", Probe: func(context.Context) error { return errAwaitingDatabase }}}, log)
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) { httpx.WriteServerError(w, true) })

	srv := httpx.NewServer("", mux, limits)
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	waitErr := database.AwaitReachable(ctx, db, wait, log)

	// Shutdown waits for every connection to go idle, and a connection that was accepted but has sent no request yet
	// counts as active for 5 s. Nothing on this server is worth waiting for, so the orchestrator must not be held up by
	// such a connection: after a short grace period the rest is closed.
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), startupProbeGrace)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		_ = srv.Close()
	}
	if err := <-serveErr; !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("app: startup probes: %w", err)
	}
	return waitErr
}

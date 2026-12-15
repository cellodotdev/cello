package health

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type blockingPinger struct{ started chan struct{} }

func (b blockingPinger) PingContext(ctx context.Context) error {
	if b.started != nil {
		b.started <- struct{}{}
	}
	<-ctx.Done()
	return ctx.Err()
}

func debugLogger(buf *bytes.Buffer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// 1 s is the kubelet's smallest probe timeout: the chart's probes.*.timeoutSeconds must stay above the /readyz deadline.
func TestReadyzAnswersBeforeTheProbeTimeout(t *testing.T) {
	var buf bytes.Buffer
	mux := http.NewServeMux()
	Routes(mux, []Check{Database(blockingPinger{})}, debugLogger(&buf))

	rec := httptest.NewRecorder()
	start := time.Now()
	mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))
	elapsed := time.Since(start)

	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503", rec.Code)
	}
	const want = `{"status":"unavailable","checks":[{"name":"database","status":"unavailable"}]}`
	if got := strings.TrimSpace(rec.Body.String()); got != want {
		t.Errorf("body = %q, want %q", got, want)
	}
	if elapsed >= time.Second {
		t.Errorf("answered after %s, want under 1s", elapsed)
	}
	if !strings.Contains(buf.String(), `"level":"ERROR"`) || !strings.Contains(buf.String(), "readiness check failed") {
		t.Errorf("log = %s, want an ERROR readiness check failed line", buf.String())
	}
}

func TestReadyzRunsChecksConcurrently(t *testing.T) {
	var started sync.WaitGroup
	started.Add(2)
	probe := func(ctx context.Context) error {
		started.Done()
		done := make(chan struct{})
		go func() { started.Wait(); close(done) }()
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	mux := http.NewServeMux()
	Routes(mux, []Check{{Name: "a", Probe: probe}, {Name: "b", Probe: probe}}, slog.New(slog.DiscardHandler))

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))

	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200 (checks ran one after another)", rec.Code)
	}
}

func TestReadyzClientGoneIsNotAFailedCheck(t *testing.T) {
	var buf bytes.Buffer
	started := make(chan struct{}, 1)
	mux := http.NewServeMux()
	Routes(mux, []Check{Database(blockingPinger{started: started})}, debugLogger(&buf))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		<-started
		cancel()
	}()
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodGet, "/readyz", nil))

	if strings.Contains(buf.String(), "readiness check failed") {
		t.Errorf("log = %s, want no readiness check failed line", buf.String())
	}
	if !strings.Contains(buf.String(), "readiness check abandoned") {
		t.Errorf("log = %s, want a readiness check abandoned line", buf.String())
	}
}

type fakePinger struct{ err error }

func (f fakePinger) PingContext(context.Context) error { return f.err }

type fakeListener bool

func (f fakeListener) Connected() bool { return bool(f) }

type fakeSchema struct {
	current, target int64
	err             error
}

func (f fakeSchema) Versions(context.Context) (int64, int64, error) {
	return f.current, f.target, f.err
}

func TestRoutes(t *testing.T) {
	tests := []struct {
		name       string
		db         error
		listening  bool
		schema     fakeSchema
		path       string
		wantStatus int
		wantBody   string
	}{
		{
			name: "all checks ok", listening: true, schema: fakeSchema{current: 2, target: 2}, path: "/readyz", wantStatus: 200,
			wantBody: `{"status":"ok","checks":[{"name":"database","status":"ok"},{"name":"task_listener","status":"ok"},{"name":"schema","status":"ok"}]}`,
		},
		{
			name: "database down", db: errors.New("down"), listening: true, schema: fakeSchema{current: 2, target: 2}, path: "/readyz", wantStatus: 503,
			wantBody: `{"status":"unavailable","checks":[{"name":"database","status":"unavailable"},{"name":"task_listener","status":"ok"},{"name":"schema","status":"ok"}]}`,
		},
		{
			name: "listener disconnected", listening: false, schema: fakeSchema{current: 2, target: 2}, path: "/readyz", wantStatus: 503,
			wantBody: `{"status":"unavailable","checks":[{"name":"database","status":"ok"},{"name":"task_listener","status":"unavailable"},{"name":"schema","status":"ok"}]}`,
		},
		{
			name: "database schema older than the binary", listening: true, schema: fakeSchema{current: 1, target: 2}, path: "/readyz", wantStatus: 503,
			wantBody: `{"status":"unavailable","checks":[{"name":"database","status":"ok"},{"name":"task_listener","status":"ok"},{"name":"schema","status":"unavailable"}]}`,
		},
		{
			name: "database schema newer than the binary", listening: true, schema: fakeSchema{current: 3, target: 2}, path: "/readyz", wantStatus: 200,
			wantBody: `{"status":"ok","checks":[{"name":"database","status":"ok"},{"name":"task_listener","status":"ok"},{"name":"schema","status":"ok"}]}`,
		},
		{
			name: "schema cannot be read", listening: true, schema: fakeSchema{err: errors.New("no table")}, path: "/readyz", wantStatus: 503,
			wantBody: `{"status":"unavailable","checks":[{"name":"database","status":"ok"},{"name":"task_listener","status":"ok"},{"name":"schema","status":"unavailable"}]}`,
		},
		{
			name: "healthz ignores every failing check", db: errors.New("down"), listening: false, schema: fakeSchema{current: 1, target: 2}, path: "/healthz", wantStatus: 200,
			wantBody: `{"status":"ok"}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mux := http.NewServeMux()
			Routes(mux, []Check{Database(fakePinger{err: tt.db}), Listening("task_listener", fakeListener(tt.listening)), Schema(tt.schema)}, slog.New(slog.DiscardHandler))

			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, tt.path, nil))

			if rec.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d", rec.Code, tt.wantStatus)
			}
			if got := strings.TrimSpace(rec.Body.String()); got != tt.wantBody {
				t.Errorf("body = %q, want %q", got, tt.wantBody)
			}
		})
	}
}

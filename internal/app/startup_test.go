package app

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cellodotdev/cello/internal/platform/backoff"
	"github.com/cellodotdev/cello/internal/platform/database"
	"github.com/cellodotdev/cello/internal/platform/httpx"
)

type switchPinger struct{ up atomic.Bool }

func (s *switchPinger) PingContext(context.Context) error {
	if s.up.Load() {
		return nil
	}
	return net.ErrClosed
}

func TestAwaitDatabaseAnswersProbesUntilTheDatabaseIsUp(t *testing.T) {
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	db := &switchPinger{}
	wait := database.Wait{Timeout: 10 * time.Second, Backoff: backoff.Policy{Base: 10 * time.Millisecond, Max: 50 * time.Millisecond}}
	done := make(chan error, 1)
	go func() {
		done <- awaitDatabase(t.Context(), slog.New(slog.DiscardHandler), ln, httpx.ServerLimits{}, db, wait)
	}()

	base := "http://" + ln.Addr().String()
	do := func(method, path string) (int, string, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, base+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, strings.TrimSpace(string(body)), resp.Header.Get("Retry-After")
	}

	if code, body, _ := do(http.MethodGet, "/healthz"); code != http.StatusOK || body != `{"status":"ok"}` {
		t.Errorf("/healthz = %d %s, want 200 ok", code, body)
	}
	const notReady = `{"status":"unavailable","checks":[{"name":"database","status":"unavailable"}]}`
	if code, body, _ := do(http.MethodGet, "/readyz"); code != http.StatusServiceUnavailable || body != notReady {
		t.Errorf("/readyz = %d %s, want 503 %s", code, body, notReady)
	}
	code, body, retryAfter := do(http.MethodPost, "/v1/workers/x/poll")
	if code != http.StatusServiceUnavailable || retryAfter != "5" || !strings.Contains(body, `"code":"unavailable"`) {
		t.Errorf("poll = %d %s Retry-After %q, want 503 unavailable with Retry-After 5", code, body, retryAfter)
	}

	db.up.Store(true)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("awaitDatabase: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("awaitDatabase did not return after the database came up")
	}
	conn, err := (&net.Dialer{Timeout: time.Second}).DialContext(t.Context(), "tcp", ln.Addr().String())
	if err == nil {
		_ = conn.Close()
		t.Error("the startup listener still accepts connections")
	}
}

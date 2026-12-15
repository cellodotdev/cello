package workers

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/cellodotdev/cello/internal/platform/authn"
	"github.com/cellodotdev/cello/internal/platform/config"
	"github.com/cellodotdev/cello/internal/platform/httpx"
)

// TestPollHeldForPollTimeoutThroughTheServer serves the poll route through the server limits the process uses: a
// poll is held for POLL_TIMEOUT and answered, because the write timeout the configuration requires leaves it room.
func TestPollHeldForPollTimeoutThroughTheServer(t *testing.T) {
	env := map[string]string{"DATABASE_URL": "x", "POLL_TIMEOUT": "1s", "HTTP_WRITE_TIMEOUT": "11s"}
	cfg, err := config.Load(func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	f := &fake{}
	mux := http.NewServeMux()
	Routes(mux, Deps{
		Registry: f, Queue: f, Waker: NewWaker(), Timing: Timing{PollTimeout: cfg.PollTimeout, RecheckInterval: time.Hour},
		MaxBodyBytes: 1 << 20, Log: slog.New(slog.DiscardHandler),
	})
	asWorker := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mux.ServeHTTP(w, r.WithContext(authn.WithPrincipal(r.Context(), testPrincipal)))
	})
	srv := httpx.NewServer("", asWorker, httpx.ServerLimits{ReadTimeout: cfg.HTTPReadTimeout, WriteTimeout: cfg.HTTPWriteTimeout, IdleTimeout: cfg.HTTPIdleTimeout})
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() { _ = srv.Close() })

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+lis.Addr().String()+"/v1/workers/"+workerID+"/poll", strings.NewReader(""))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)

	if held := time.Since(start); held < cfg.PollTimeout {
		t.Errorf("poll answered after %v, want it held for the poll timeout %v", held, cfg.PollTimeout)
	}
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != `{"tasks":[]}` {
		t.Fatalf("response = %d %s, want 200 {\"tasks\":[]}", resp.StatusCode, body)
	}
}

// TestStoppedWakerAnswersHeldPoll503 shuts a server down while a poll is held: the poll answers 503 shutting_down with
// Retry-After at once (as RegisterOnShutdown(waker.Stop) arranges), and Shutdown does not wait for the poll timeout.
func TestStoppedWakerAnswersHeldPoll503(t *testing.T) {
	f := &fake{}
	waker := NewWaker()
	mux := http.NewServeMux()
	Routes(mux, Deps{
		Registry: f, Queue: f, Waker: waker, Timing: Timing{PollTimeout: 10 * time.Second, RecheckInterval: time.Hour},
		MaxBodyBytes: 1 << 20, Log: slog.New(slog.DiscardHandler),
	})
	asWorker := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mux.ServeHTTP(w, r.WithContext(authn.WithPrincipal(r.Context(), testPrincipal)))
	})
	srv := httpx.NewServer("", asWorker, httpx.ServerLimits{ReadTimeout: time.Minute, WriteTimeout: time.Minute, IdleTimeout: time.Minute})
	srv.RegisterOnShutdown(waker.Stop)
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(lis) }()

	type answer struct {
		status int
		header http.Header
		body   string
		err    error
	}
	answered := make(chan answer, 1)
	go func() {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+lis.Addr().String()+"/v1/workers/"+workerID+"/poll", strings.NewReader(""))
		if err != nil {
			answered <- answer{err: err}
			return
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			answered <- answer{err: err}
			return
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		answered <- answer{status: resp.StatusCode, header: resp.Header, body: string(body)}
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		f.mu.Lock()
		claims := f.claims
		f.mu.Unlock()
		if claims > 0 {
			break // the poll is held
		}
		if time.Now().After(deadline) {
			t.Fatal("the poll never reached the store")
		}
		time.Sleep(5 * time.Millisecond)
	}

	shutdown := make(chan error, 1)
	start := time.Now()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		shutdown <- srv.Shutdown(ctx)
	}()

	select {
	case a := <-answered:
		if a.err != nil {
			t.Fatal(a.err)
		}
		if a.status != http.StatusServiceUnavailable || a.header.Get("Retry-After") != "1" || !strings.Contains(a.body, `"code":"shutting_down"`) {
			t.Errorf("held poll = %d, Retry-After %q, %s; want 503, 1 and code shutting_down", a.status, a.header.Get("Retry-After"), a.body)
		}
	case <-time.After(time.Second):
		t.Fatal("the held poll was not answered within 1s of the shutdown")
	}
	if err := <-shutdown; err != nil {
		t.Errorf("Shutdown() = %v, want nil", err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("Shutdown took %v", took)
	}
}

// TestPollAfterStopDoesNotClaim answers a poll that arrives once the waker is stopped without touching the queue: a task
// claimed now could not be delivered before the process ends.
func TestPollAfterStopDoesNotClaim(t *testing.T) {
	f := &fake{}
	waker := NewWaker()
	waker.Stop()
	rec := do(t, newMux(f, waker, testTiming()), http.MethodPost, "/v1/workers/"+workerID+"/poll", "")
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") != "1" || !strings.Contains(rec.Body.String(), `"code":"shutting_down"`) {
		t.Errorf("poll = %d, Retry-After %q, %s; want 503, 1 and code shutting_down", rec.Code, rec.Header().Get("Retry-After"), rec.Body)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.claims != 0 {
		t.Errorf("Claim was called %d times, want 0", f.claims)
	}
}

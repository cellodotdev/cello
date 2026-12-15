//go:build integration

package app

import (
	"context"
	"database/sql"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/cellodotdev/cello/internal/platform/backoff"
	"github.com/cellodotdev/cello/internal/platform/database"
	"github.com/cellodotdev/cello/internal/platform/httpx"
)

func statusOf(t *testing.T, url string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

// awaitBehindStoppedProxy starts awaitDatabase against a pool whose Postgres is behind a stopped proxy.
func awaitBehindStoppedProxy(t *testing.T, wait database.Wait) (proxy *pgProxy, db *sql.DB, base string, done chan error) {
	t.Helper()
	direct := os.Getenv("DATABASE_URL")
	if direct == "" {
		t.Fatal("DATABASE_URL is required for integration tests")
	}
	proxy = newPGProxy(t, direct)
	proxy.Stop()
	db, err := database.NewPool(proxy.URL(direct), database.Pool{MaxOpen: 2, MaxIdle: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done = make(chan error, 1)
	go func() {
		done <- awaitDatabase(t.Context(), slog.New(slog.DiscardHandler), ln, httpx.ServerLimits{}, db, wait)
	}()
	return proxy, db, "http://" + ln.Addr().String(), done
}

func TestStartupWaitsForADatabaseThatComesBack(t *testing.T) {
	proxy, db, base, done := awaitBehindStoppedProxy(t, database.Wait{
		Timeout: 30 * time.Second,
		Backoff: backoff.Policy{Base: 100 * time.Millisecond, Max: 500 * time.Millisecond, Jitter: 0.2},
	})

	time.Sleep(2 * time.Second)
	if got := statusOf(t, base+"/readyz"); got != http.StatusServiceUnavailable {
		t.Errorf("/readyz while the database is down = %d, want 503", got)
	}
	if got := statusOf(t, base+"/healthz"); got != http.StatusOK {
		t.Errorf("/healthz while the database is down = %d, want 200", got)
	}

	proxy.Start()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("awaitDatabase: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("awaitDatabase did not return within 5s of the database coming back")
	}
	if err := db.PingContext(t.Context()); err != nil {
		t.Errorf("ping after startup: %v", err)
	}
}

func TestStartupGivesUpWhenTheDatabaseStaysDown(t *testing.T) {
	_, _, _, done := awaitBehindStoppedProxy(t, database.Wait{
		Timeout: time.Second,
		Backoff: backoff.Policy{Base: 100 * time.Millisecond, Max: 500 * time.Millisecond},
	})

	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "database: ping:") {
			t.Errorf("error = %v, want one containing %q", err, "database: ping:")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("awaitDatabase did not give up")
	}
}

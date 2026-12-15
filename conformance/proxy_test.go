package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
)

const resultPath = "/v1/workers/w/tasks/t/result"

// newTestProxy returns a proxy in front of an upstream that answers every request 200 "upstream", except
// polls, which answer with the next entry of polls (the last one repeats).
func newTestProxy(t *testing.T, polls ...string) (*proxy, *httptest.Server) {
	t.Helper()
	var polled atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/poll") {
			i := min(int(polled.Add(1))-1, len(polls)-1)
			_, _ = io.WriteString(w, polls[i])
			return
		}
		_, _ = io.WriteString(w, "upstream")
	}))
	t.Cleanup(upstream.Close)
	u, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	p := newProxy(u)
	front := httptest.NewServer(p)
	t.Cleanup(front.Close)
	return p, front
}

func send(t *testing.T, base, method, path string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, base+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(body)
}

func expect(t *testing.T, base, method, path string, wantStatus int, wantBody string) {
	t.Helper()
	status, body := send(t, base, method, path)
	if status != wantStatus || body != wantBody {
		t.Fatalf("%s %s = %d %q, want %d %q", method, path, status, body, wantStatus, wantBody)
	}
}

func TestProxyPassesThroughByDefault(t *testing.T) {
	_, front := newTestProxy(t)
	expect(t, front.URL, http.MethodPost, resultPath, http.StatusOK, "upstream")
	expect(t, front.URL, http.MethodGet, "/v1/workers", http.StatusOK, "upstream")
}

func TestProxyFailNext(t *testing.T) {
	p, front := newTestProxy(t)
	p.FailNext(http.MethodPost, "/result", 2, http.StatusInternalServerError)

	expect(t, front.URL, http.MethodGet, resultPath, http.StatusOK, "upstream") // another method
	expect(t, front.URL, http.MethodPost, "/v1/workers/w/heartbeat", http.StatusOK, "upstream")
	expect(t, front.URL, http.MethodPost, resultPath, http.StatusInternalServerError, internalErrorBody)
	expect(t, front.URL, http.MethodPost, resultPath, http.StatusInternalServerError, internalErrorBody)
	expect(t, front.URL, http.MethodPost, resultPath, http.StatusOK, "upstream")
}

func TestProxyDropNextDelivery(t *testing.T) {
	const empty, assigned = `{"tasks":[]}`, `{"tasks":[{"id":"t"}]}`
	p, front := newTestProxy(t, empty, assigned, assigned)
	p.DropNextDelivery()

	expect(t, front.URL, http.MethodPost, "/v1/workers/w/poll", http.StatusOK, empty)
	status, _ := send(t, front.URL, http.MethodPost, "/v1/workers/w/poll")
	if status != http.StatusBadGateway {
		t.Fatalf("poll that assigned a task = %d, want 502", status)
	}
	expect(t, front.URL, http.MethodPost, "/v1/workers/w/poll", http.StatusOK, assigned)
}

func TestProxyResetClearsFaults(t *testing.T) {
	const assigned = `{"tasks":[{"id":"t"}]}`
	p, front := newTestProxy(t, assigned)
	p.FailNext(http.MethodPost, "/result", 1, http.StatusInternalServerError)
	p.DropNextDelivery()
	p.Reset()

	expect(t, front.URL, http.MethodPost, resultPath, http.StatusOK, "upstream")
	expect(t, front.URL, http.MethodPost, "/v1/workers/w/poll", http.StatusOK, assigned)
}

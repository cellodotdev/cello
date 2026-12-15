package auditx

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/cellodotdev/cello/internal/platform/authn"
)

type sink struct {
	records []Record
	err     error
}

func (s *sink) Append(_ context.Context, r Record) error {
	s.records = append(s.records, r)
	return s.err
}

const runID = "11111111-1111-1111-1111-111111111111"

var caller = authn.Principal{Username: "system:serviceaccount:team-a:api", Namespace: "team-a", ServiceAccount: "api"}

// serve registers handler under pattern on a mux and serves one request to it as principal p (nil: anonymous).
func serve(t *testing.T, rec *Recorder, pattern, path string, p *authn.Principal, handler http.HandlerFunc) *httptest.ResponseRecorder {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc(pattern, rec.Wrap(handler))
	ctx := t.Context()
	if p != nil {
		ctx = authn.WithPrincipal(ctx, *p)
	}
	method, _, _ := strings.Cut(pattern, " ")
	req := httptest.NewRequestWithContext(ctx, method, path, nil)
	req.RemoteAddr = "10.1.2.3:51234"
	out := httptest.NewRecorder()
	mux.ServeHTTP(out, req)
	return out
}

func TestWrapRecordsOneRecordPerCall(t *testing.T) {
	s := &sink{}
	rec := &Recorder{Sink: s, Log: slog.New(slog.DiscardHandler)}
	before := time.Now()
	serve(t, rec, "POST /v1/pipelines/{namespace}/{name}/runs", "/v1/pipelines/team-a/etl/runs", &caller, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
	})

	if len(s.records) != 1 {
		t.Fatalf("records = %+v, want one", s.records)
	}
	got := s.records[0]
	want := Record{
		Principal: caller.Username, Method: "POST", Route: "/v1/pipelines/{namespace}/{name}/runs", Status: 201,
		Namespace: "team-a", Pipeline: "etl", SourceAddress: "10.1.2.3",
	}
	got.At = time.Time{}
	if got != want {
		t.Errorf("record = %+v, want %+v", got, want)
	}
	if s.records[0].At.Before(before) || s.records[0].At.After(time.Now()) {
		t.Errorf("At = %v, want the time of the call", s.records[0].At)
	}
}

func TestWrapRecordsRejectionsAndTheDefaultStatus(t *testing.T) {
	tests := []struct {
		name    string
		handler http.HandlerFunc
		want    int
	}{
		{name: "forbidden", handler: func(w http.ResponseWriter, _ *http.Request) { authn.Forbidden(w, "no") }, want: 403},
		{name: "implicit 200", handler: func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }, want: 200},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &sink{}
			serve(t, &Recorder{Sink: s, Log: slog.New(slog.DiscardHandler)}, "POST /v1/runs/{runId}/cancel", "/v1/runs/"+runID+"/cancel", &caller, tt.handler)
			if len(s.records) != 1 || s.records[0].Status != tt.want || s.records[0].RunID != runID {
				t.Fatalf("records = %+v, want one with status %d and the run id", s.records, tt.want)
			}
		})
	}
}

func TestWrapIgnoresPathValuesThatAreNotUUIDs(t *testing.T) {
	s := &sink{}
	serve(t, &Recorder{Sink: s, Log: slog.New(slog.DiscardHandler)}, "DELETE /v1/workers/{workerId}", "/v1/workers/not-a-uuid", &caller, func(http.ResponseWriter, *http.Request) {})
	if len(s.records) != 1 || s.records[0].WorkerID != "" {
		t.Fatalf("records = %+v, want one without a worker id", s.records)
	}
}

func TestAnnotateSetsWhatThePathLacks(t *testing.T) {
	s := &sink{}
	serve(t, &Recorder{Sink: s, Log: slog.New(slog.DiscardHandler)}, "POST /v1/runs/{runId}/cancel", "/v1/runs/"+runID+"/cancel", &caller, func(_ http.ResponseWriter, r *http.Request) {
		Annotate(r.Context(), "team-b", "etl", "", "")
	})
	if len(s.records) != 1 {
		t.Fatalf("records = %+v", s.records)
	}
	if got := s.records[0]; got.Namespace != "team-b" || got.Pipeline != "etl" || got.RunID != runID {
		t.Errorf("record = %+v, want namespace and pipeline set and the run id kept", got)
	}
	Annotate(t.Context(), "x", "y", "z", "w") // outside a wrapped handler: does nothing
}

func TestWrapDoesNotRecordWithoutAPrincipal(t *testing.T) {
	s := &sink{}
	out := serve(t, &Recorder{Sink: s, Log: slog.New(slog.DiscardHandler)}, "POST /v1/runs/{runId}/cancel", "/v1/runs/"+runID+"/cancel", nil, func(w http.ResponseWriter, _ *http.Request) {
		authn.Unauthenticated(w, "no token")
	})
	if out.Code != http.StatusUnauthorized || len(s.records) != 0 {
		t.Fatalf("status %d, records %+v; want a 401 that leaves no record", out.Code, s.records)
	}
}

func TestWrapKeepsTheResponseWhenTheSinkFails(t *testing.T) {
	s := &sink{err: errors.New("db down")}
	out := serve(t, &Recorder{Sink: s, Log: slog.New(slog.DiscardHandler)}, "POST /v1/runs/{runId}/cancel", "/v1/runs/"+runID+"/cancel", &caller, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	if out.Code != http.StatusOK || len(s.records) != 1 {
		t.Fatalf("status %d, appends %d; want the call served and the append tried", out.Code, len(s.records))
	}
}

func TestWrapWithoutARecorderPassesThrough(t *testing.T) {
	called := false
	next := func(http.ResponseWriter, *http.Request) { called = true }
	for _, rec := range []*Recorder{nil, {}} {
		called = false
		rec.Wrap(next)(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))
		if !called {
			t.Errorf("recorder %+v did not serve the handler", rec)
		}
	}
}

package workers

import (
	"context"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/cellodotdev/cello/internal/platform/auditx"
)

type auditSink struct{ records []auditx.Record }

func (s *auditSink) Append(_ context.Context, r auditx.Record) error {
	s.records = append(s.records, r)
	return nil
}

// scopedFake answers WorkerSession with a scoped session owned by testPrincipal.
type scopedFake struct{ *fake }

func (scopedFake) WorkerSession(context.Context, string) (Session, error) {
	return Session{Principal: testPrincipal.Subject(), Scope: &Scope{Namespace: "team-a", Pipeline: "etl"}}, nil
}

func TestWorkerCallsAreAudited(t *testing.T) {
	sink := &auditSink{}
	f := &fake{}
	mux := http.NewServeMux()
	Routes(mux, Deps{
		Registry: scopedFake{f}, Queue: f, Waker: NewWaker(), Timing: testTiming(), MaxBodyBytes: 1 << 20, BareTasks: true,
		Audit: &auditx.Recorder{Sink: sink, Log: slog.New(slog.DiscardHandler)}, Log: slog.New(slog.DiscardHandler),
	})
	const workerPath = "/v1/workers/" + workerID
	calls := []struct {
		method, path, body string
		want               auditx.Record
	}{
		{http.MethodPost, "/v1/workers", `{"name":"p","tasks":["a"],"scope":{"namespace":"team-a","pipeline":"etl"}}`,
			auditx.Record{Method: "POST", Route: "/v1/workers", Status: 201, Namespace: "team-a", Pipeline: "etl", WorkerID: workerID}},
		{http.MethodPost, "/v1/workers", `{"name":"p","tasks":["a"],"scope":{"namespace":"team-b","pipeline":"etl"}}`,
			auditx.Record{Method: "POST", Route: "/v1/workers", Status: 201, Namespace: "team-b", Pipeline: "etl", WorkerID: workerID}},
		{http.MethodPost, workerPath + "/drain", ``,
			auditx.Record{Method: "POST", Route: "/v1/workers/{workerId}/drain", Status: 204, Namespace: "team-a", Pipeline: "etl", WorkerID: workerID}},
		{http.MethodDelete, workerPath, ``,
			auditx.Record{Method: "DELETE", Route: "/v1/workers/{workerId}", Status: 204, Namespace: "team-a", Pipeline: "etl", WorkerID: workerID}},
		{http.MethodPost, "/v1/tasks", `{"name":"extract"}`, auditx.Record{Method: "POST", Route: "/v1/tasks", Status: 201}},
		// Not audited: heartbeat, poll and the reads.
		{http.MethodPost, workerPath + "/heartbeat", `{"activeTaskIds":[]}`, auditx.Record{}},
		{http.MethodPost, workerPath + "/poll", ``, auditx.Record{}},
		{http.MethodGet, "/v1/workers", ``, auditx.Record{}},
	}
	for _, c := range calls {
		before := len(sink.records)
		rec := do(t, mux, c.method, c.path, c.body)
		audited := len(sink.records) - before
		if c.want == (auditx.Record{}) {
			if audited != 0 {
				t.Errorf("%s %s was audited: %+v", c.method, c.path, sink.records[before:])
			}
			continue
		}
		if audited != 1 {
			t.Fatalf("%s %s (status %d) wrote %d records, want one", c.method, c.path, rec.Code, audited)
		}
		got := sink.records[before]
		c.want.Principal = testPrincipal.Username
		got.At, got.SourceAddress = time.Time{}, ""
		if got != c.want {
			t.Errorf("%s %s: record = %+v, want %+v", c.method, c.path, got, c.want)
		}
	}
}

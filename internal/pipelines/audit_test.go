package pipelines

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/cellodotdev/cello/internal/platform/auditx"
	"github.com/cellodotdev/cello/internal/platform/authn"
)

type fakeAuditSink struct{ records []auditx.Record }

func (s *fakeAuditSink) Append(_ context.Context, r auditx.Record) error {
	s.records = append(s.records, r)
	return nil
}

func TestMutatingCallsAreAudited(t *testing.T) {
	const otherRun = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
	teamA := authn.Principal{Username: "system:serviceaccount:team-a:api", Namespace: "team-a", ServiceAccount: "api"}
	foreignRun := emailRun()
	foreignRun.ID = otherRun
	tests := []struct {
		name      string
		principal authn.Principal
		trigger   *fakeTrigger
		path      string
		want      auditx.Record // At and SourceAddress are checked apart
		wantCode  int
	}{
		{
			name: "a trigger that creates a run", principal: clusterPrincipal, trigger: &fakeTrigger{run: emailRun(), created: true}, path: emailRunPath, wantCode: 201,
			want: auditx.Record{Principal: clusterPrincipal.Username, Method: "POST", Route: "/v1/pipelines/{namespace}/{name}/runs", Status: 201, Namespace: "cello-dev", Pipeline: "customer-email"},
		},
		{
			name: "a trigger of an unknown pipeline", principal: clusterPrincipal, trigger: &fakeTrigger{err: ErrPipelineNotFound}, path: emailRunPath, wantCode: 404,
			want: auditx.Record{Principal: clusterPrincipal.Username, Method: "POST", Route: "/v1/pipelines/{namespace}/{name}/runs", Status: 404, Namespace: "cello-dev", Pipeline: "customer-email"},
		},
		{
			name: "a trigger in another namespace is rejected and recorded", principal: teamA, trigger: &fakeTrigger{}, path: emailRunPath, wantCode: 403,
			want: auditx.Record{Principal: teamA.Username, Method: "POST", Route: "/v1/pipelines/{namespace}/{name}/runs", Status: 403, Namespace: "cello-dev", Pipeline: "customer-email"},
		},
		{
			name: "a cancel of another namespace's run names that namespace", principal: teamA, trigger: &fakeTrigger{run: foreignRun}, path: "/v1/runs/" + otherRun + "/cancel", wantCode: 404,
			want: auditx.Record{Principal: teamA.Username, Method: "POST", Route: "/v1/runs/{runId}/cancel", Status: 404, Namespace: "cello-dev", Pipeline: "customer-email", RunID: otherRun},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sink := &fakeAuditSink{}
			mux := http.NewServeMux()
			Routes(mux, Deps{
				Pipelines: &fakeLister{}, Runs: &fakeRunLister{}, Trigger: tt.trigger, Control: fakeControl{run: foreignRun}, Tasks: &fakeRunTasks{},
				MaxBodyBytes: 1 << 20, Audit: &auditx.Recorder{Sink: sink, Log: slog.New(slog.DiscardHandler)}, Log: slog.New(slog.DiscardHandler),
			})
			req := httptest.NewRequestWithContext(authn.WithPrincipal(t.Context(), tt.principal), http.MethodPost, tt.path, strings.NewReader(`{}`))
			req.RemoteAddr = "192.0.2.7:4000"
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			if rec.Code != tt.wantCode {
				t.Fatalf("status = %d, want %d; body %s", rec.Code, tt.wantCode, rec.Body)
			}
			if len(sink.records) != 1 {
				t.Fatalf("records = %+v, want exactly one", sink.records)
			}
			got := sink.records[0]
			if got.At.IsZero() || got.SourceAddress != "192.0.2.7" {
				t.Errorf("record = %+v, want a time and the source host 192.0.2.7", got)
			}
			got.At, got.SourceAddress = time.Time{}, ""
			if got != tt.want {
				t.Errorf("record = %+v, want %+v", got, tt.want)
			}
		})
	}
}

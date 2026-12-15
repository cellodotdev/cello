package pipelines

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/util/yaml"

	"github.com/cellodotdev/cello/api/v1alpha1"
	"github.com/cellodotdev/cello/internal/platform/authn"
	"github.com/cellodotdev/cello/internal/platform/contract"
)

// testVerifier accepts the token "sa" as a cluster-wide ServiceAccount, "team" as one limited to its namespace
// team-a and "user" as a user that is not a ServiceAccount.
func testVerifier() authn.Verifier {
	return authn.VerifierFunc(func(_ context.Context, token string) (authn.Principal, error) {
		switch token {
		case "sa":
			return clusterPrincipal, nil
		case "team":
			return authn.Principal{Username: "system:serviceaccount:team-a:api", Namespace: "team-a", ServiceAccount: "api"}, nil
		case "user":
			return authn.Principal{Username: "alice"}, nil
		}
		return authn.Principal{}, authn.ErrUnauthenticated
	})
}

func loadSpec(t *testing.T, path string) *contract.Spec {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := yaml.ToJSON(raw)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := contract.Parse(doc)
	if err != nil {
		t.Fatal(err)
	}
	return spec
}

// TestContract serves every documented response of the orchestrator API through the real routes and checks
// route set, status codes and bodies against the OpenAPI file (ADR-0010).
func TestContract(t *testing.T) {
	// The bare task routes of the same file are served by internal/workers and covered there, the audit route by internal/audit.
	spec := loadSpec(t, "../../docs/protocol/orchestrator-v1.openapi.yaml").
		Subset(func(op contract.Operation) bool {
			return !strings.HasPrefix(op.Path, "/v1/tasks") && !strings.HasPrefix(op.Path, "/v1/audit")
		})
	var patterns []string
	for _, r := range routes(Deps{}) {
		patterns = append(patterns, r.pattern)
	}
	suite := contract.NewSuite(t, spec, patterns)

	const id = "11111111-1111-1111-1111-111111111111"
	running := emailRun()
	running.ID = id
	failed := running
	failed.State = RunFailed
	failed.ErrorMessage = "stage fetch-template: boom"
	failed.FinishedAt = ptr(running.StartedAt.Add(time.Second))
	failed.ScheduledAt = &running.StartedAt
	stages := []v1alpha1.Stage{{Name: "fetch-template", Image: "x"}}
	listed := []Run{{ID: id, Namespace: "cello-dev", Name: "customer-email", State: RunRunning, Stages: stages, StartedAt: running.StartedAt}}
	events := []StoredEvent{{Seq: 3, Type: EventRunStarted, At: running.StartedAt, Detail: []byte(`{"trigger":"api"}`)}}

	type contractCase struct {
		name   string
		mod    func(*Deps)
		token  string // bearer token; "sa" (cluster-wide) when empty
		method string
		path   string
		body   string
		header http.Header
		want   int
	}
	// The cases run twice. First with a store that fails with a statement error, which answers 500 internal; then, for
	// every case that expects 500, with a store that cannot reach Postgres, which answers 503 unavailable.
	build := func(boom error) []contractCase {
		return []contractCase{
			{name: "list pipelines", method: "GET", path: "/v1/pipelines", want: 200,
				mod: func(d *Deps) {
					d.Pipelines = &fakeLister{pipelines: []Pipeline{{Namespace: "cello-dev", Name: "hello", Generation: 1, StageCount: 2, ObservedAt: running.StartedAt}}}
				}},
			{name: "pipeline detail", method: "GET", path: "/v1/pipelines/cello-dev/hello", want: 200,
				mod: func(d *Deps) {
					d.Pipelines = &fakeLister{pipeline: Pipeline{Namespace: "cello-dev", Name: "hello", Generation: 1, StageCount: 1, ObservedAt: running.StartedAt,
						Spec: []byte(`{"schedule":"* * * * *","stages":[{"name":"fetch-template","image":"x","command":["run"],"fanOut":"PerItem"}]}`), NextRunAt: &running.StartedAt,
						Acceptance: Acceptance{Status: "True", Reason: "Recorded", Message: "ok"}}}
					d.Runs = &fakeRunLister{runs: listed}
				}},
			{name: "pipeline detail of an unknown pipeline", method: "GET", path: "/v1/pipelines/nope/nope", want: 404,
				mod: func(d *Deps) { d.Pipelines = &fakeLister{err: ErrPipelineNotFound} }},
			{name: "pipeline detail of another namespace", token: "team", method: "GET", path: "/v1/pipelines/cello-dev/hello", want: 403},
			{name: "pipeline detail fails", method: "GET", path: "/v1/pipelines/cello-dev/hello", want: 500, mod: func(d *Deps) { d.Pipelines = &fakeLister{err: boom} }},
			{name: "list pipelines fails", method: "GET", path: "/v1/pipelines", want: 500, mod: func(d *Deps) { d.Pipelines = &fakeLister{err: boom} }},

			{name: "trigger creates", method: "POST", path: emailRunPath, body: `{"input":{"a":1}}`, want: 201,
				mod: func(d *Deps) { d.Trigger = &fakeTrigger{run: running, created: true} }},
			{name: "trigger finds the existing run", method: "POST", path: emailRunPath, header: http.Header{"Idempotency-Key": {"k"}}, want: 200,
				mod: func(d *Deps) { d.Trigger = &fakeTrigger{run: running} }},
			{name: "trigger above the rate limit", method: "POST", path: emailRunPath, want: 429,
				mod: func(d *Deps) { d.TriggerLimit = refusingLimiter{} }},
			{name: "trigger in another namespace", token: "team", method: "POST", path: emailRunPath, want: 403},
			{name: "trigger with a malformed body", method: "POST", path: emailRunPath, body: `{`, want: 400},
			{name: "trigger unknown pipeline", method: "POST", path: emailRunPath, want: 404,
				mod: func(d *Deps) { d.Trigger = &fakeTrigger{err: ErrPipelineNotFound} }},
			{name: "trigger suspended pipeline", method: "POST", path: emailRunPath, want: 409,
				mod: func(d *Deps) { d.Trigger = &fakeTrigger{err: ErrPipelineSuspended} }},
			{name: "trigger body too large", method: "POST", path: emailRunPath, body: `{"input":"` + strings.Repeat("a", 64) + `"}`, want: 413,
				mod: func(d *Deps) { d.MaxBodyBytes = 16 }},
			{name: "trigger fails", method: "POST", path: emailRunPath, want: 500, mod: func(d *Deps) { d.Trigger = &fakeTrigger{err: boom} }},

			{name: "list runs", method: "GET", path: "/v1/runs", want: 200, mod: func(d *Deps) { d.Runs = &fakeRunLister{runs: listed, more: true} }},
			{name: "list runs with a bad state", method: "GET", path: "/v1/runs?state=bogus", want: 400},
			{name: "list runs fails", method: "GET", path: "/v1/runs", want: 500, mod: func(d *Deps) { d.Runs = &fakeRunLister{err: boom} }},

			{name: "get run", method: "GET", path: "/v1/runs/" + id, want: 200,
				mod: func(d *Deps) {
					d.Trigger = &fakeTrigger{run: failed}
					d.TaskReader = &fakeTaskReader{counts: []StageTaskCount{{StageIndex: 0, State: "failed", Count: 1}}}
				}},
			{name: "get run of another namespace", token: "team", method: "GET", path: "/v1/runs/" + id, want: 404,
				mod: func(d *Deps) { d.Trigger = &fakeTrigger{run: failed} }},
			{name: "get unknown run", method: "GET", path: "/v1/runs/nope", want: 404},
			{name: "get run fails to count tasks", method: "GET", path: "/v1/runs/" + id, want: 500,
				mod: func(d *Deps) { d.Trigger = &fakeTrigger{run: failed}; d.TaskReader = &fakeTaskReader{countsErr: boom} }},
			{name: "get run fails", method: "GET", path: "/v1/runs/" + id, want: 500, mod: func(d *Deps) { d.Trigger = &fakeTrigger{err: boom} }},

			{name: "list run tasks", method: "GET", path: "/v1/runs/" + id + "/tasks", want: 200,
				mod: func(d *Deps) {
					d.Trigger = &fakeTrigger{run: running}
					d.TaskReader = &fakeTaskReader{tasks: []RunTask{{ID: id, Name: "fetch-template", State: "assigned", Attempt: 1, WorkerID: id, AssignedAt: &running.StartedAt}}, more: true}
				}},
			{name: "list run tasks with a bad state", method: "GET", path: "/v1/runs/" + id + "/tasks?state=done", want: 400},
			{name: "list tasks of an unknown run", method: "GET", path: "/v1/runs/" + id + "/tasks", want: 404,
				mod: func(d *Deps) { d.Trigger = &fakeTrigger{err: ErrRunNotFound} }},
			{name: "list run tasks fails", method: "GET", path: "/v1/runs/" + id + "/tasks", want: 500,
				mod: func(d *Deps) { d.Trigger = &fakeTrigger{run: running}; d.TaskReader = &fakeTaskReader{listErr: boom} }},
			{name: "list queues", method: "GET", path: "/v1/queues", want: 200,
				mod: func(d *Deps) {
					d.Queues = &fakeQueueReader{stats: []QueueStat{{TaskName: "enrich", Queued: 2, Assigned: 1, OldestQueuedAge: time.Minute, Workers: 1, Capacity: 2}}}
				}},
			{name: "list queues fails", method: "GET", path: "/v1/queues", want: 500, mod: func(d *Deps) { d.Queues = &fakeQueueReader{err: boom} }},
			{name: "events", method: "GET", path: "/v1/runs/" + id + "/events", want: 200,
				mod: func(d *Deps) { d.Events = &fakeEvents{events: events, more: true} }},
			{name: "events with a bad limit", method: "GET", path: "/v1/runs/" + id + "/events?limit=0", want: 400},
			{name: "events of an unknown run", method: "GET", path: "/v1/runs/nope/events", want: 404},
			{name: "events fail", method: "GET", path: "/v1/runs/" + id + "/events", want: 500, mod: func(d *Deps) { d.Events = &fakeEvents{err: boom} }},

			{name: "cancel", method: "POST", path: "/v1/runs/" + id + "/cancel", want: 200, mod: func(d *Deps) { d.Control = fakeControl{run: failed} }},
			{name: "cancel unknown run", method: "POST", path: "/v1/runs/nope/cancel", want: 404},
			{name: "cancel fails", method: "POST", path: "/v1/runs/" + id + "/cancel", want: 500, mod: func(d *Deps) { d.Control = fakeControl{err: boom} }},

			{name: "retry", method: "POST", path: "/v1/runs/" + id + "/retry", want: 200,
				mod: func(d *Deps) { d.Trigger = &fakeTrigger{run: failed}; d.Control = fakeControl{run: running} }},
			{name: "retry unknown run", method: "POST", path: "/v1/runs/" + id + "/retry", want: 404,
				mod: func(d *Deps) { d.Trigger = &fakeTrigger{err: ErrRunNotFound} }},
			{name: "retry a run that is not failed", method: "POST", path: "/v1/runs/" + id + "/retry", want: 409,
				mod: func(d *Deps) { d.Trigger = &fakeTrigger{run: running} }},
			{name: "retry fails", method: "POST", path: "/v1/runs/" + id + "/retry", want: 500,
				mod: func(d *Deps) { d.Trigger = &fakeTrigger{err: boom} }},
		}
	}
	tests := build(errors.New("db down"))
	unavailable := fmt.Errorf("db: %w", &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED})
	for _, c := range build(unavailable) {
		if c.want == 500 {
			c.name += " while the database is unavailable"
			c.want = 503
			tests = append(tests, c)
		}
	}
	handler := func(mux *http.ServeMux) http.Handler {
		return authn.Middleware(testVerifier(), slog.New(slog.DiscardHandler), mux)
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := Deps{
				Pipelines: &fakeLister{}, Runs: &fakeRunLister{}, Trigger: &fakeTrigger{}, Control: fakeControl{}, Tasks: &fakeRunTasks{}, TaskReader: &fakeTaskReader{}, Queues: &fakeQueueReader{},
				Events: &fakeEvents{}, MaxBodyBytes: 1 << 20, Log: slog.New(slog.DiscardHandler),
			}
			if tt.mod != nil {
				tt.mod(&d)
			}
			mux := http.NewServeMux()
			Routes(mux, d)
			req := httptest.NewRequestWithContext(t.Context(), tt.method, tt.path, strings.NewReader(tt.body))
			req.Header.Set("Authorization", "Bearer "+cmp.Or(tt.token, "sa"))
			for k, v := range tt.header {
				req.Header[k] = v
			}
			if rec := suite.Serve(t, handler(mux), req); rec.Code != tt.want {
				t.Fatalf("status = %d, want %d; body %s", rec.Code, tt.want, rec.Body)
			}
		})
	}

	mux := http.NewServeMux()
	Routes(mux, Deps{})
	for _, route := range routes(Deps{}) {
		method, path := contract.SamplePath(route.pattern)
		for _, tt := range []struct {
			name, authorization string
			wantStatus          int
			wantCode            string
		}{
			{"without a credential", "", http.StatusUnauthorized, authn.CodeUnauthenticated},
			{"with a user that is not a ServiceAccount", "Bearer user", http.StatusForbidden, authn.CodeForbidden},
		} {
			t.Run(route.pattern+" "+tt.name, func(t *testing.T) {
				req := httptest.NewRequestWithContext(t.Context(), method, path, nil)
				if tt.authorization != "" {
					req.Header.Set("Authorization", tt.authorization)
				}
				rec := suite.Serve(t, handler(mux), req)
				var body struct{ Code string }
				if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || rec.Code != tt.wantStatus || body.Code != tt.wantCode {
					t.Fatalf("response = %d %s, want %d %s", rec.Code, rec.Body, tt.wantStatus, tt.wantCode)
				}
			})
		}
	}
	for _, op := range spec.Operations() {
		if !slices.Equal(op.Security, []string{"serviceAccountToken"}) {
			t.Errorf("%s security = %v, want [serviceAccountToken]", op.Pattern(), op.Security)
		}
	}
	suite.Finish(t)
}

// refusingLimiter allows nothing and asks the caller to wait 1500 ms, which Retry-After rounds up to 2 s.
type refusingLimiter struct{}

func (refusingLimiter) Allow(string) (bool, time.Duration) { return false, 1500 * time.Millisecond }

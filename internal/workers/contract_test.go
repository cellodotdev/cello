package workers

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

	"github.com/cellodotdev/cello/internal/platform/authn"
	"github.com/cellodotdev/cello/internal/platform/contract"
)

// teamPrincipal is a ServiceAccount without a cluster-wide grant: it acts in the namespace team-a only.
var teamPrincipal = authn.Principal{Username: "system:serviceaccount:team-a:api", Namespace: "team-a", ServiceAccount: "api"}

// testVerifier accepts the token "sa" as a cluster-wide ServiceAccount, "team" as one limited to its namespace and
// "user" as a user that is not a ServiceAccount.
func testVerifier() authn.Verifier {
	return authn.VerifierFunc(func(_ context.Context, token string) (authn.Principal, error) {
		switch token {
		case "sa":
			return testPrincipal, nil
		case "team":
			return teamPrincipal, nil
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

// brokenStore is a PayloadStore whose storage is down.
type brokenStore struct{}

func (brokenStore) Put(context.Context, string, io.Reader, int64) error { return errors.New("s3 down") }
func (brokenStore) Get(context.Context, string) (io.ReadCloser, int64, error) {
	return nil, 0, errors.New("s3 down")
}

// TestContract serves every documented response of the worker protocol through the real routes and checks
// route set, status codes and bodies against the OpenAPI file (ADR-0010).
func TestContract(t *testing.T) {
	spec := loadSpec(t, "../../docs/protocol/worker-v1.openapi.yaml")
	var patterns []string
	for _, r := range routes(Deps{}) {
		patterns = append(patterns, r.pattern)
	}
	suite := contract.NewSuite(t, spec, patterns)

	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	task := Task{ID: taskID, Name: "extract", State: StateQueued, Attempt: 1, MaxAttempts: 1, Input: json.RawMessage(`{"a":1}`), CreatedAt: now}
	const workerPath = "/v1/workers/" + workerID
	const badWorkerPath = "/v1/workers/nope"
	const taskPath = workerPath + "/tasks/" + taskID
	const badTaskPath = workerPath + "/tasks/nope"
	register := `{"name":"pod-1","tasks":["extract"]}`
	bigBody := `{"name":"` + strings.Repeat("a", 64) + `"}`
	small := func(d *Deps) { d.MaxBodyBytes = 16 }
	store := func(d *Deps) { d.Payloads, d.MaxPayloadBytes = newMemStore(nil), 1<<20 }

	build := func(boom error) []contractCase {
		tests := []contractCase{
			{name: "register", f: &fake{}, mod: func(d *Deps) { d.Timing.PollTimeout = 20 * time.Second }, method: "POST", path: "/v1/workers", body: register, want: 201},
			{name: "register with a malformed body", f: &fake{}, method: "POST", path: "/v1/workers", body: `{`, want: 400},
			{name: "register body too large", f: &fake{}, mod: small, method: "POST", path: "/v1/workers", body: bigBody, want: 413},
			{name: "register fails", f: &fake{err: boom}, method: "POST", path: "/v1/workers", body: register, want: 500},
			{name: "register unscoped without a cluster-wide grant", f: &fake{}, token: "team", method: "POST", path: "/v1/workers", body: register, want: 403},
			{name: "register scoped to another namespace", f: &fake{}, token: "team", method: "POST", path: "/v1/workers", want: 403,
				body: `{"name":"pod-1","tasks":["extract"],"scope":{"namespace":"other","pipeline":"p"}}`},

			{name: "list workers", method: "GET", path: "/v1/workers", want: 200,
				f: &fake{workers: []Worker{{ID: workerID, Name: "pod-1", TaskNames: []string{"extract"}, Capacity: 2, ActiveTasks: 1,
					Lifecycle: LifecycleLongRunning, ProtocolVersion: Protocol11, RegisteredAt: now, LastSeenAt: now}}}},
			{name: "list workers with a bad filter", f: &fake{}, method: "GET", path: "/v1/workers?available=maybe", want: 400},
			{name: "list workers fails", f: &fake{err: boom}, method: "GET", path: "/v1/workers", want: 500},

			{name: "deregister", f: &fake{}, method: "DELETE", path: workerPath, want: 204},
			{name: "deregister fails", f: &fake{err: boom}, method: "DELETE", path: workerPath, want: 500},

			{name: "drain", f: &fake{}, method: "POST", path: workerPath + "/drain", want: 204},
			{name: "drain unknown worker", f: &fake{}, method: "POST", path: badWorkerPath + "/drain", want: 404},
			{name: "drain fails", f: &fake{err: boom}, method: "POST", path: workerPath + "/drain", want: 500},

			{name: "heartbeat", f: &fake{stop: []string{taskID}}, method: "POST", path: workerPath + "/heartbeat", body: `{"activeTaskIds":["` + taskID + `"]}`, want: 200},
			{name: "heartbeat without activeTaskIds", f: &fake{}, method: "POST", path: workerPath + "/heartbeat", body: `{}`, want: 400},
			{name: "heartbeat unknown worker", f: &fake{}, method: "POST", path: badWorkerPath + "/heartbeat", body: `{"activeTaskIds":[]}`, want: 404},
			{name: "heartbeat body too large", f: &fake{}, mod: small, method: "POST", path: workerPath + "/heartbeat", body: bigBody, want: 413},
			{name: "heartbeat fails", f: &fake{err: boom}, method: "POST", path: workerPath + "/heartbeat", body: `{"activeTaskIds":[]}`, want: 500},

			{name: "poll", method: "POST", path: workerPath + "/poll", want: 200,
				f: &fake{claim: func(int) ([]Task, error) { return []Task{task}, nil }}},
			{name: "poll unknown worker", f: &fake{}, method: "POST", path: badWorkerPath + "/poll", want: 404},
			{name: "poll fails", f: &fake{err: boom}, method: "POST", path: workerPath + "/poll", want: 500},
			{name: "poll on a replica that is shutting down", f: &fake{}, mod: func(d *Deps) { d.Waker.Stop() }, method: "POST", path: workerPath + "/poll", want: 503},

			{name: "result", f: &fake{}, method: "POST", path: taskPath + "/result", body: `{"status":"succeeded","output":1}`, want: 204},
			{name: "result with a bad status", f: &fake{}, method: "POST", path: taskPath + "/result", body: `{"status":"x"}`, want: 400},
			{name: "result for a task that is not assigned", f: &fake{}, method: "POST", path: badTaskPath + "/result", body: `{"status":"succeeded"}`, want: 409},
			{name: "result body too large", f: &fake{}, mod: small, method: "POST", path: taskPath + "/result", body: bigBody, want: 413},
			{name: "result fails", f: &fake{err: boom}, method: "POST", path: taskPath + "/result", body: `{"status":"succeeded"}`, want: 500},

			{name: "input", f: &fake{task: task}, method: "GET", path: taskPath + "/input", want: 200},
			{name: "input object is gone", method: "GET", path: taskPath + "/input", want: 404, mod: store,
				f: &fake{task: Task{ID: taskID, Input: json.RawMessage(`null`), InputRef: "inputs/gone"}}},
			{name: "input of a task that is not assigned", f: &fake{}, method: "GET", path: badTaskPath + "/input", want: 409},
			{name: "input fails", f: &fake{err: boom}, method: "GET", path: taskPath + "/input", want: 500},

			{name: "output", f: &fake{task: task}, mod: store, method: "PUT", path: taskPath + "/output", body: `{"r":1}`, want: 201},
			{name: "output without Content-Length", f: &fake{task: task}, mod: store, method: "PUT", path: taskPath + "/output", body: `{"r":1}`, noLength: true, want: 400},
			{name: "output of a task that is not assigned", f: &fake{}, mod: store, method: "PUT", path: badTaskPath + "/output", body: `{"r":1}`, want: 409},
			{name: "output without object storage", f: &fake{task: task}, method: "PUT", path: taskPath + "/output", body: `{"r":1}`, want: 413},
			{name: "output store fails", f: &fake{task: task}, method: "PUT", path: taskPath + "/output", body: `{"r":1}`, want: 500, notDatabase: true,
				mod: func(d *Deps) { d.Payloads, d.MaxPayloadBytes = brokenStore{}, 1<<20 }},
			{name: "output of a task whose lookup fails", f: &fake{err: boom}, mod: store, method: "PUT", path: taskPath + "/output", body: `{"r":1}`, want: 500},

			// Another credential's worker is a 403, and the store behind the route is never called.
			{name: "deregister another credential's worker", f: &fake{owner: "pod:someone-else"}, method: "DELETE", path: workerPath, want: 403},
			{name: "drain another credential's worker", f: &fake{owner: "pod:someone-else"}, method: "POST", path: workerPath + "/drain", want: 403},
			{name: "heartbeat for another credential's worker", f: &fake{owner: "pod:someone-else"}, method: "POST", path: workerPath + "/heartbeat", body: `{"activeTaskIds":[]}`, want: 403},
			{name: "poll for another credential's worker", f: &fake{owner: "pod:someone-else"}, method: "POST", path: workerPath + "/poll", want: 403},
			{name: "result for another credential's worker", f: &fake{owner: "pod:someone-else"}, method: "POST", path: taskPath + "/result", body: `{"status":"succeeded"}`, want: 403},
			{name: "input for another credential's worker", f: &fake{owner: "pod:someone-else"}, method: "GET", path: taskPath + "/input", want: 403},
			{name: "output for another credential's worker", f: &fake{owner: "pod:someone-else"}, mod: store, method: "PUT", path: taskPath + "/output", body: `{"r":1}`, want: 403},
		}
		return append(tests, taskContractCases(task, boom)...)
	}
	serveContractCases(t, suite, withUnavailableTwins(build))
	checkAuthentication(t, suite, spec, patterns)
	suite.Finish(t)
}

// TestOrchestratorContractTasks serves the bare task routes against orchestrator-v1.openapi.yaml, which documents
// them as well: the orchestrator serves them from this module and the rest of that file from internal/pipelines.
func TestOrchestratorContractTasks(t *testing.T) {
	isTaskRoute := func(path string) bool { return strings.HasPrefix(path, "/v1/tasks") }
	spec := loadSpec(t, "../../docs/protocol/orchestrator-v1.openapi.yaml").
		Subset(func(op contract.Operation) bool { return isTaskRoute(op.Path) })
	var patterns []string
	for _, r := range routes(Deps{}) {
		if _, path, _ := strings.Cut(r.pattern, " "); isTaskRoute(path) {
			patterns = append(patterns, r.pattern)
		}
	}
	suite := contract.NewSuite(t, spec, patterns)

	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	task := Task{ID: taskID, Name: "extract", State: StateQueued, Attempt: 1, MaxAttempts: 1, Input: json.RawMessage(`{"a":1}`), CreatedAt: now}
	serveContractCases(t, suite, withUnavailableTwins(func(boom error) []contractCase { return taskContractCases(task, boom) }))

	checkAuthentication(t, suite, spec, patterns)
	suite.Finish(t)
}

// checkAuthentication serves every route of patterns through authn.Middleware without a credential and with a
// user that is not a ServiceAccount, and requires every operation of spec to need the ServiceAccount token.
func checkAuthentication(t *testing.T, suite *contract.Suite, spec *contract.Spec, patterns []string) {
	t.Helper()
	mux := http.NewServeMux()
	Routes(mux, Deps{BareTasks: true})
	h := authn.Middleware(testVerifier(), slog.New(slog.DiscardHandler), mux)
	for _, pattern := range patterns {
		method, path := contract.SamplePath(pattern)
		for _, tt := range []struct {
			name, authorization string
			wantStatus          int
			wantCode            string
		}{
			{"without a credential", "", http.StatusUnauthorized, authn.CodeUnauthenticated},
			{"with a user that is not a ServiceAccount", "Bearer user", http.StatusForbidden, authn.CodeForbidden},
		} {
			t.Run(pattern+" "+tt.name, func(t *testing.T) {
				req := httptest.NewRequestWithContext(t.Context(), method, path, nil)
				if tt.authorization != "" {
					req.Header.Set("Authorization", tt.authorization)
				}
				rec := suite.Serve(t, h, req)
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
}

// contractCase is one request served through the real routes; want is the documented status it must produce.
type contractCase struct {
	name     string
	f        *fake
	mod      func(*Deps)
	token    string // bearer token; "sa" (cluster-wide) when empty
	method   string
	path     string
	body     string
	noLength bool // send without Content-Length
	want     int

	notDatabase bool // a 500 that comes from object storage, not Postgres: no 503 twin
}

// withUnavailableTwins runs the cases twice. First with a store that fails with a statement error, which answers 500
// internal; then, for every case that expects 500 because of the database, with a store that cannot reach Postgres: 503
// unavailable.
func withUnavailableTwins(build func(boom error) []contractCase) []contractCase {
	tests := build(errors.New("db down"))
	unavailable := fmt.Errorf("db: %w", &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED})
	for _, c := range build(unavailable) {
		if c.want == 500 && !c.notDatabase {
			c.name += " while the database is unavailable"
			c.want = 503
			tests = append(tests, c)
		}
	}
	return tests
}

// taskContractCases are the cases of the bare task routes, which two spec files document.
func taskContractCases(task Task, boom error) []contractCase {
	bigBody := `{"name":"` + strings.Repeat("a", 64) + `"}`
	small := func(d *Deps) { d.MaxBodyBytes = 16 }
	return []contractCase{
		{name: "enqueue is not found without bare tasks", f: &fake{}, mod: func(d *Deps) { d.BareTasks = false }, method: "POST", path: "/v1/tasks", body: `{"name":"extract"}`, want: 404},
		{name: "enqueue", method: "POST", path: "/v1/tasks", body: `{"name":"extract","input":{"a":1}}`, want: 201, f: &fake{task: task}},
		{name: "enqueue with a bad name", f: &fake{}, method: "POST", path: "/v1/tasks", body: `{"name":"Bad_Name"}`, want: 400},
		{name: "enqueue body too large", f: &fake{}, mod: small, method: "POST", path: "/v1/tasks", body: bigBody, want: 413},
		{name: "enqueue fails", f: &fake{err: boom}, method: "POST", path: "/v1/tasks", body: `{"name":"extract"}`, want: 500},

		{name: "get task", f: &fake{task: task}, method: "GET", path: "/v1/tasks/" + taskID, want: 200},
		{name: "enqueue without a cluster-wide grant", f: &fake{task: task}, token: "team", method: "POST", path: "/v1/tasks", body: `{"name":"extract"}`, want: 403},
		{name: "get a bare task without a cluster-wide grant", f: &fake{task: task}, token: "team", method: "GET", path: "/v1/tasks/" + taskID, want: 404},
		{name: "get unknown task", f: &fake{}, method: "GET", path: "/v1/tasks/nope", want: 404},
		{name: "get task fails", f: &fake{err: boom}, method: "GET", path: "/v1/tasks/" + taskID, want: 500},
	}
}

// serveContractCases serves every case through a fresh mux and checks the response against the suite's spec.
func serveContractCases(t *testing.T, suite *contract.Suite, cases []contractCase) {
	t.Helper()
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			d := Deps{Registry: tt.f, Queue: tt.f, Waker: NewWaker(), Timing: testTiming(), MaxBodyBytes: 1 << 20, BareTasks: true, Log: slog.New(slog.DiscardHandler)}
			if tt.mod != nil {
				tt.mod(&d)
			}
			mux := http.NewServeMux()
			Routes(mux, d)
			req := httptest.NewRequestWithContext(t.Context(), tt.method, tt.path, strings.NewReader(tt.body))
			req.Header.Set("Authorization", "Bearer "+cmp.Or(tt.token, "sa"))
			if tt.noLength {
				req.ContentLength = -1
			}
			h := authn.Middleware(testVerifier(), slog.New(slog.DiscardHandler), mux)
			if rec := suite.Serve(t, h, req); rec.Code != tt.want {
				t.Fatalf("status = %d, want %d; body %s", rec.Code, tt.want, rec.Body)
			}
		})
	}
}

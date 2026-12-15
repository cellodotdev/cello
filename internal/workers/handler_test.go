package workers

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/cellodotdev/cello/internal/platform/authn"
)

const (
	workerID = "0198a3c4-0000-7000-8000-000000000001"
	taskID   = "0198a3c4-0000-7000-8000-000000000002"
)

// testPrincipal is the credential of the requests that do sends: a pod-bound ServiceAccount token.
var testPrincipal = authn.Principal{
	Username: "system:serviceaccount:cello-dev:default", Namespace: "cello-dev", ServiceAccount: "default",
	PodName: "pod-1", PodUID: "0198a3c4-0000-7000-8000-0000000000aa",
	ClusterWide: true, PayloadReader: true, // the tests register unscoped workers, queue bare tasks and read their payloads
}

// fake implements Registry and Queue; every method records its arguments and returns the configured outcome.
type fake struct {
	mu sync.Mutex

	registered    []Registration
	heartbeats    int
	heartbeatIDs  []string
	deregistered  int
	drained       int
	completed     []Result
	enqueuedInput []json.RawMessage
	claims        int

	err     error
	workers []Worker
	task    Task
	claim   func(call int) ([]Task, error)
	retryIn time.Duration
	stop    []string
	filter  WorkerFilter // what ListWorkers received

	owner    string // subject that owns every session; "none": a session from before authentication; default testPrincipal
	ownerErr error
}

func (f *fake) Register(_ context.Context, r Registration) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.registered = append(f.registered, r)
	return workerID, f.err
}

func (f *fake) Heartbeat(_ context.Context, _ string, ids []string, _ time.Duration) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heartbeats++
	f.heartbeatIDs = ids
	return f.stop, f.err
}

func (f *fake) Drain(context.Context, string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.drained++
	return f.err
}

func (f *fake) Deregister(context.Context, string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deregistered++
	return f.err
}

func (f *fake) ListWorkers(_ context.Context, filter WorkerFilter) ([]Worker, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.filter = filter
	return f.workers, f.err
}

func (f *fake) Enqueue(_ context.Context, name string, input json.RawMessage) (Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.enqueuedInput = append(f.enqueuedInput, input)
	t := f.task
	t.Name = name
	return t, f.err
}

func (f *fake) GetTask(context.Context, string) (Task, error) { return f.task, f.err }

func (f *fake) Claim(context.Context, string) ([]Task, time.Duration, error) {
	f.mu.Lock()
	f.claims++
	call := f.claims
	f.mu.Unlock()
	if f.claim != nil {
		tasks, err := f.claim(call)
		return tasks, f.retryIn, err
	}
	return nil, f.retryIn, f.err
}

func (f *fake) AssignedTask(context.Context, string, string) (Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.task, f.err
}

func (f *fake) Complete(_ context.Context, _, _ string, r Result) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.completed = append(f.completed, r)
	return f.err
}

// WorkerSession answers with the credential that owns the session: ownerErr if set, "" for owner "none" (a
// session from before authentication), owner if set, else testPrincipal. It never fails with err, so the
// error cases of the routes behind it keep their statuses.
func (f *fake) WorkerSession(context.Context, string) (Session, error) {
	switch {
	case f.ownerErr != nil:
		return Session{}, f.ownerErr
	case f.owner == "none":
		return Session{}, nil
	case f.owner != "":
		return Session{Principal: f.owner}, nil
	}
	return Session{Principal: testPrincipal.Subject()}, nil
}

func testTiming() Timing {
	return Timing{HeartbeatInterval: 10 * time.Second, WorkerTimeout: 30 * time.Second, PollTimeout: 50 * time.Millisecond, RecheckInterval: time.Hour}
}

func newMux(f *fake, waker *Waker, timing Timing) *http.ServeMux {
	mux := http.NewServeMux()
	Routes(mux, Deps{Registry: f, Queue: f, Waker: waker, Timing: timing, MaxBodyBytes: 1 << 20, BareTasks: true, Log: slog.New(slog.DiscardHandler)})
	return mux
}

func do(t *testing.T, mux http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	return doAs(t, mux, &testPrincipal, method, path, body)
}

// doAs serves the request as principal p, as authn.Middleware would; nil sends it anonymously.
func doAs(t *testing.T, mux http.Handler, p *authn.Principal, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	ctx := t.Context()
	if p != nil {
		ctx = authn.WithPrincipal(ctx, *p)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body)))
	return rec
}

func assertBody(t *testing.T, rec *httptest.ResponseRecorder, status int, want string) {
	t.Helper()
	if rec.Code != status {
		t.Fatalf("status = %d, want %d; body %s", rec.Code, status, rec.Body)
	}
	if want == "" {
		return
	}
	if got := strings.TrimSpace(rec.Body.String()); got != want {
		t.Fatalf("body = %s\nwant   %s", got, want)
	}
}

func errBody(code, text string) string {
	b, _ := json.Marshal(errorResponse{Code: code, Error: text})
	return string(b)
}

func TestRegister(t *testing.T) {
	t.Run("valid with defaults", func(t *testing.T) {
		f := &fake{}
		timing := testTiming()
		timing.PollTimeout = 20 * time.Second
		rec := do(t, newMux(f, NewWaker(), timing), http.MethodPost, "/v1/workers", `{"name":"pod-1","tasks":["extract","load"],"extra":true}`)
		assertBody(t, rec, http.StatusCreated, `{"workerId":"`+workerID+`","heartbeatIntervalSeconds":10,"workerTimeoutSeconds":30,"pollTimeoutSeconds":20,"maxInlineBytes":1048576,"maxPayloadBytes":0,"protocolVersion":"1.0","features":[]}`)
		if len(f.registered) != 1 {
			t.Fatalf("registered = %+v", f.registered)
		}
		r := f.registered[0]
		if r.Name != "pod-1" || r.Capacity != 1 || r.Lifecycle != LifecycleLongRunning || len(r.TaskNames) != 2 || r.ProtocolVersion != Protocol10 {
			t.Fatalf("registration = %+v", r)
		}
		if r.Principal != testPrincipal.Subject() {
			t.Fatalf("registration principal = %q, want %q", r.Principal, testPrincipal.Subject())
		}
	})

	t.Run("a registration without a scope has none", func(t *testing.T) {
		for _, body := range []string{`{"name":"p","tasks":["a"]}`, `{"name":"p","tasks":["a"],"scope":null}`} {
			f := &fake{}
			assertBody(t, do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, "/v1/workers", body), http.StatusCreated, "")
			if f.registered[0].Scope != nil {
				t.Fatalf("registration of %s = %+v, want no scope", body, f.registered[0])
			}
		}
	})

	t.Run("a scope is parsed", func(t *testing.T) {
		f := &fake{}
		rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, "/v1/workers",
			`{"name":"p","tasks":["a"],"scope":{"namespace":"shop","pipeline":"orders.v2"}}`)
		assertBody(t, rec, http.StatusCreated, "")
		if got := f.registered[0].Scope; got == nil || *got != (Scope{Namespace: "shop", Pipeline: "orders.v2"}) {
			t.Fatalf("scope = %+v, want shop/orders.v2", got)
		}
	})

	t.Run("rejects an invalid scope", func(t *testing.T) {
		tests := []struct{ name, scope, want string }{
			{"empty", `{}`, "scope needs namespace and pipeline"},
			{"namespace only", `{"namespace":"shop"}`, "scope needs namespace and pipeline"},
			{"pipeline only", `{"pipeline":"orders"}`, "scope needs namespace and pipeline"},
			{"namespace with a dot", `{"namespace":"shop.prod","pipeline":"orders"}`, "scope.namespace must be a DNS-1123 label"},
			{"namespace in capitals", `{"namespace":"Shop","pipeline":"orders"}`, "scope.namespace must be a DNS-1123 label"},
			{"pipeline with a slash", `{"namespace":"shop","pipeline":"a/b"}`, "scope.pipeline must be a DNS-1123 subdomain"},
			{"pipeline with an underscore", `{"namespace":"shop","pipeline":"my_orders"}`, "scope.pipeline must be a DNS-1123 subdomain"},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				f := &fake{}
				rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, "/v1/workers", `{"name":"p","tasks":["a"],"scope":`+tt.scope+`}`)
				assertBody(t, rec, http.StatusBadRequest, errBody("invalid_request", tt.want))
				if len(f.registered) != 0 {
					t.Fatalf("registered %+v despite the invalid scope", f.registered)
				}
			})
		}
	})

	t.Run("negotiates the highest offered version", func(t *testing.T) {
		f := &fake{}
		timing := testTiming()
		timing.PollTimeout = 20 * time.Second
		rec := do(t, newMux(f, NewWaker(), timing), http.MethodPost, "/v1/workers", `{"name":"pod-1","tasks":["extract"],"protocolVersions":["1.0","1.1"]}`)
		assertBody(t, rec, http.StatusCreated, `{"workerId":"`+workerID+`","heartbeatIntervalSeconds":10,"workerTimeoutSeconds":30,"pollTimeoutSeconds":20,"maxInlineBytes":1048576,"maxPayloadBytes":0,"protocolVersion":"1.1","features":["stop-list","deadline","result-retry","stage-pause","task-metadata","drain","payload-ref","trace-context","queue-scope"]}`)
		if f.registered[0].ProtocolVersion != Protocol11 {
			t.Fatalf("registration = %+v", f.registered[0])
		}
	})

	t.Run("ignores versions it does not know", func(t *testing.T) {
		f := &fake{}
		rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, "/v1/workers", `{"name":"p","tasks":["a"],"protocolVersions":["0.9","1.0","7.3"]}`)
		assertBody(t, rec, http.StatusCreated, "")
		if f.registered[0].ProtocolVersion != Protocol10 {
			t.Fatalf("registration = %+v", f.registered[0])
		}
		if !strings.Contains(rec.Body.String(), `"features":[]`) {
			t.Fatalf("body = %s", rec.Body)
		}
	})

	t.Run("null protocolVersions is 1.0", func(t *testing.T) {
		f := &fake{}
		rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, "/v1/workers", `{"name":"p","tasks":["a"],"protocolVersions":null}`)
		assertBody(t, rec, http.StatusCreated, "")
		if f.registered[0].ProtocolVersion != Protocol10 {
			t.Fatalf("registration = %+v", f.registered[0])
		}
	})

	t.Run("single-task with explicit capacity 1", func(t *testing.T) {
		f := &fake{}
		rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, "/v1/workers", `{"name":"p","tasks":["a"],"capacity":1,"lifecycle":"single-task"}`)
		assertBody(t, rec, http.StatusCreated, "")
		if f.registered[0].Lifecycle != LifecycleSingleTask {
			t.Fatalf("registration = %+v", f.registered[0])
		}
	})

	invalidBodies := map[string]string{
		"malformed json":                 `{"name":`,
		"missing name":                   `{"tasks":["a"]}`,
		"empty tasks":                    `{"name":"p","tasks":[]}`,
		"bad task name":                  `{"name":"p","tasks":["Bad_Name"]}`,
		"duplicate task name":            `{"name":"p","tasks":["a","a"]}`,
		"capacity zero":                  `{"name":"p","tasks":["a"],"capacity":0}`,
		"capacity too large":             `{"name":"p","tasks":["a"],"capacity":1025}`,
		"single-task with capacity 2":    `{"name":"p","tasks":["a"],"capacity":2,"lifecycle":"single-task"}`,
		"unknown lifecycle":              `{"name":"p","tasks":["a"],"lifecycle":"forever"}`,
		"task name ends with hyphen":     `{"name":"p","tasks":["a-"]}`,
		"task name longer than 63 chars": `{"name":"p","tasks":["` + strings.Repeat("a", 64) + `"]}`,
		"no supported protocol version":  `{"name":"p","tasks":["a"],"protocolVersions":["2.0"]}`,
		"empty protocolVersions":         `{"name":"p","tasks":["a"],"protocolVersions":[]}`,
	}
	for name, body := range invalidBodies {
		t.Run("rejects "+name, func(t *testing.T) {
			f := &fake{}
			rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, "/v1/workers", body)
			assertBody(t, rec, http.StatusBadRequest, "")
			if !strings.Contains(rec.Body.String(), `"code":"invalid_request"`) {
				t.Fatalf("body = %s", rec.Body)
			}
			if len(f.registered) != 0 {
				t.Fatal("store was called")
			}
		})
	}

	t.Run("rejects oversized body", func(t *testing.T) {
		body := `{"name":"` + strings.Repeat("x", 1<<20) + `","tasks":["a"]}`
		rec := do(t, newMux(&fake{}, NewWaker(), testTiming()), http.MethodPost, "/v1/workers", body)
		assertBody(t, rec, http.StatusRequestEntityTooLarge, errBody("payload_too_large", "request body too large"))
	})
}

func TestHeartbeat(t *testing.T) {
	path := "/v1/workers/" + workerID + "/heartbeat"
	tests := []struct {
		name       string
		path, body string
		err        error
		status     int
		code       string
		wantCalled bool
	}{
		{name: "ok", path: path, body: `{"activeTaskIds":["` + taskID + `"]}`, status: http.StatusOK, wantCalled: true},
		{name: "empty list ok", path: path, body: `{"activeTaskIds":[]}`, status: http.StatusOK, wantCalled: true},
		{name: "unknown worker", path: path, body: `{"activeTaskIds":[]}`, err: ErrWorkerNotFound, status: http.StatusNotFound, code: "worker_not_found", wantCalled: true},
		{name: "non-uuid path", path: "/v1/workers/nope/heartbeat", body: `{"activeTaskIds":[]}`, status: http.StatusNotFound, code: "worker_not_found"},
		{name: "missing activeTaskIds", path: path, body: `{}`, status: http.StatusBadRequest, code: "invalid_request"},
		{name: "non-uuid entry", path: path, body: `{"activeTaskIds":["nope"]}`, status: http.StatusBadRequest, code: "invalid_request"},
		{name: "store failure", path: path, body: `{"activeTaskIds":[]}`, err: errors.New("db down"), status: http.StatusInternalServerError, code: "internal", wantCalled: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &fake{err: tt.err}
			rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, tt.path, tt.body)
			if rec.Code != tt.status {
				t.Fatalf("status = %d, want %d; body %s", rec.Code, tt.status, rec.Body)
			}
			if tt.code != "" && !strings.Contains(rec.Body.String(), `"code":"`+tt.code+`"`) {
				t.Fatalf("body = %s, want code %s", rec.Body, tt.code)
			}
			if (f.heartbeats == 1) != tt.wantCalled {
				t.Fatalf("heartbeat calls = %d, want called=%v", f.heartbeats, tt.wantCalled)
			}
		})
	}
}

func TestHeartbeatStopList(t *testing.T) {
	path := "/v1/workers/" + workerID + "/heartbeat"
	body := `{"activeTaskIds":["` + taskID + `"]}`

	t.Run("lists the tasks to stop", func(t *testing.T) {
		f := &fake{stop: []string{taskID}}
		rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, path, body)
		assertBody(t, rec, http.StatusOK, `{"stopTaskIds":["`+taskID+`"]}`)
	})

	t.Run("always present, empty when none", func(t *testing.T) {
		rec := do(t, newMux(&fake{}, NewWaker(), testTiming()), http.MethodPost, path, body)
		assertBody(t, rec, http.StatusOK, `{"stopTaskIds":[]}`)
	})
}

func TestPoll(t *testing.T) {
	path := "/v1/workers/" + workerID + "/poll"
	assigned := Task{ID: taskID, Name: "extract", Input: json.RawMessage(`{"a":1}`), Attempt: 1, MaxAttempts: 1}

	t.Run("returns claimed tasks", func(t *testing.T) {
		f := &fake{claim: func(int) ([]Task, error) { return []Task{assigned}, nil }}
		rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, path, "")
		assertBody(t, rec, http.StatusOK, `{"tasks":[{"id":"`+taskID+`","name":"extract","input":{"a":1},"attempt":1,"maxAttempts":1,"priority":0}]}`)
	})

	t.Run("holds then returns an empty list", func(t *testing.T) {
		f := &fake{}
		start := time.Now()
		rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, path, "")
		assertBody(t, rec, http.StatusOK, `{"tasks":[]}`)
		if time.Since(start) < 40*time.Millisecond {
			t.Fatalf("returned after %v, want the hold", time.Since(start))
		}
	})

	t.Run("wake re-queries", func(t *testing.T) {
		waker := NewWaker()
		firstClaim := make(chan struct{})
		f := &fake{claim: func(call int) ([]Task, error) {
			if call == 1 {
				close(firstClaim)
				return nil, nil
			}
			return []Task{assigned}, nil
		}}
		timing := testTiming()
		timing.PollTimeout = 5 * time.Second
		go func() {
			<-firstClaim
			waker.Wake()
		}()
		start := time.Now()
		rec := do(t, newMux(f, waker, timing), http.MethodPost, path, "")
		assertBody(t, rec, http.StatusOK, `{"tasks":[{"id":"`+taskID+`","name":"extract","input":{"a":1},"attempt":1,"maxAttempts":1,"priority":0}]}`)
		if time.Since(start) > 2*time.Second {
			t.Fatalf("took %v, want well under the 5s hold", time.Since(start))
		}
	})

	t.Run("retry hint re-queries when a delayed task is due", func(t *testing.T) {
		f := &fake{retryIn: 20 * time.Millisecond, claim: func(call int) ([]Task, error) {
			if call == 1 {
				return nil, nil
			}
			return []Task{assigned}, nil
		}}
		timing := testTiming()
		timing.PollTimeout = 5 * time.Second // RecheckInterval is an hour: only the hint can wake the poll
		start := time.Now()
		rec := do(t, newMux(f, NewWaker(), timing), http.MethodPost, path, "")
		assertBody(t, rec, http.StatusOK, `{"tasks":[{"id":"`+taskID+`","name":"extract","input":{"a":1},"attempt":1,"maxAttempts":1,"priority":0}]}`)
		if time.Since(start) > 2*time.Second {
			t.Fatalf("took %v, want about the 20ms hint", time.Since(start))
		}
	})

	t.Run("stop ends the hold with 503", func(t *testing.T) {
		waker := NewWaker()
		timing := testTiming()
		timing.PollTimeout = 5 * time.Second
		time.AfterFunc(20*time.Millisecond, waker.Stop)
		start := time.Now()
		rec := do(t, newMux(&fake{}, waker, timing), http.MethodPost, path, "")
		assertBody(t, rec, http.StatusServiceUnavailable, errBody("shutting_down", "this orchestrator replica is shutting down; poll again"))
		if time.Since(start) > 2*time.Second {
			t.Fatalf("took %v", time.Since(start))
		}
	})

	t.Run("unknown worker", func(t *testing.T) {
		rec := do(t, newMux(&fake{err: ErrWorkerNotFound}, NewWaker(), testTiming()), http.MethodPost, path, "")
		assertBody(t, rec, http.StatusNotFound, errBody("worker_not_found", "worker not found"))
	})

	t.Run("non-uuid worker id", func(t *testing.T) {
		f := &fake{}
		rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, "/v1/workers/nope/poll", "")
		assertBody(t, rec, http.StatusNotFound, errBody("worker_not_found", "worker not found"))
		if f.claims != 0 {
			t.Fatal("store was called")
		}
	})
}

func TestResult(t *testing.T) {
	path := "/v1/workers/" + workerID + "/tasks/" + taskID + "/result"

	t.Run("succeeded passes output through", func(t *testing.T) {
		f := &fake{}
		rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, path, `{"status":"succeeded","output":{"k":[1,2]}}`)
		assertBody(t, rec, http.StatusNoContent, "")
		if got := f.completed[0]; got.State != StateSucceeded || string(got.Output) != `{"k":[1,2]}` {
			t.Fatalf("result = %+v", got)
		}
	})

	t.Run("succeeded without output stores null", func(t *testing.T) {
		f := &fake{}
		assertBody(t, do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, path, `{"status":"succeeded"}`), http.StatusNoContent, "")
		if got := string(f.completed[0].Output); got != "null" {
			t.Fatalf("output = %q", got)
		}
	})

	t.Run("failed carries the message", func(t *testing.T) {
		f := &fake{}
		assertBody(t, do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, path, `{"status":"failed","error":{"message":"boom"}}`), http.StatusNoContent, "")
		if got := f.completed[0]; got.State != StateFailed || got.ErrorMessage != "boom" {
			t.Fatalf("result = %+v", got)
		}
	})

	t.Run("failed is retryable by default", func(t *testing.T) {
		f := &fake{}
		do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, path, `{"status":"failed","error":{"message":"boom"}}`)
		if f.completed[0].NonRetryable {
			t.Fatalf("result = %+v, want retryable", f.completed[0])
		}
		f = &fake{}
		do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, path, `{"status":"failed","error":{"message":"boom"},"retryable":true}`)
		if f.completed[0].NonRetryable {
			t.Fatalf("result = %+v, want retryable", f.completed[0])
		}
	})

	t.Run("failed with retryable false", func(t *testing.T) {
		f := &fake{}
		body := `{"status":"failed","error":{"message":"boom"},"retryable":false}`
		assertBody(t, do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, path, body), http.StatusNoContent, "")
		if got := f.completed[0]; got.State != StateFailed || !got.NonRetryable {
			t.Fatalf("result = %+v", got)
		}
	})

	t.Run("retry with every field", func(t *testing.T) {
		f := &fake{}
		body := `{"status":"retry","retryAfterSeconds":30,"countAttempt":false,"error":{"message":"rate limited"}}`
		assertBody(t, do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, path, body), http.StatusNoContent, "")
		got := f.completed[0]
		if got.State != ResultRetry || got.RetryAfter == nil || *got.RetryAfter != 30*time.Second || !got.Uncounted || got.ErrorMessage != "rate limited" {
			t.Fatalf("result = %+v", got)
		}
	})

	t.Run("retry defaults", func(t *testing.T) {
		f := &fake{}
		assertBody(t, do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, path, `{"status":"retry"}`), http.StatusNoContent, "")
		got := f.completed[0]
		if got.State != ResultRetry || got.RetryAfter != nil || got.Uncounted || got.ErrorMessage != "retry requested" {
			t.Fatalf("result = %+v", got)
		}
	})

	t.Run("retry accepts the bounds of retryAfterSeconds", func(t *testing.T) {
		for _, seconds := range []string{"0", "86400"} {
			f := &fake{}
			rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, path, `{"status":"retry","retryAfterSeconds":`+seconds+`}`)
			assertBody(t, rec, http.StatusNoContent, "")
		}
	})

	t.Run("retryAfterSeconds out of range", func(t *testing.T) {
		for _, seconds := range []string{"-1", "86401"} {
			f := &fake{}
			rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, path, `{"status":"retry","retryAfterSeconds":`+seconds+`}`)
			assertBody(t, rec, http.StatusBadRequest, errBody("invalid_request", "retryAfterSeconds must be between 0 and 86400"))
			if len(f.completed) != 0 {
				t.Fatal("store was called")
			}
		}
	})

	t.Run("unknown status text", func(t *testing.T) {
		rec := do(t, newMux(&fake{}, NewWaker(), testTiming()), http.MethodPost, path, `{"status":"done"}`)
		assertBody(t, rec, http.StatusBadRequest, errBody("invalid_request", "status must be succeeded, failed or retry"))
	})

	for name, body := range map[string]string{
		"failed without message": `{"status":"failed"}`,
		"failed empty message":   `{"status":"failed","error":{"message":""}}`,
		"unknown status":         `{"status":"done"}`,
		"missing status":         `{}`,
	} {
		t.Run("rejects "+name, func(t *testing.T) {
			f := &fake{}
			assertBody(t, do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, path, body), http.StatusBadRequest, "")
			if len(f.completed) != 0 {
				t.Fatal("store was called")
			}
		})
	}

	t.Run("not assigned", func(t *testing.T) {
		rec := do(t, newMux(&fake{err: ErrTaskNotAssigned}, NewWaker(), testTiming()), http.MethodPost, path, `{"status":"succeeded"}`)
		assertBody(t, rec, http.StatusConflict, errBody("task_not_assigned", "task is not assigned to this worker"))
	})

	t.Run("non-uuid task id", func(t *testing.T) {
		f := &fake{}
		rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, "/v1/workers/"+workerID+"/tasks/nope/result", `{"status":"succeeded"}`)
		assertBody(t, rec, http.StatusConflict, errBody("task_not_assigned", "task is not assigned to this worker"))
		if len(f.completed) != 0 {
			t.Fatal("store was called")
		}
	})
}

func TestDeregister(t *testing.T) {
	f := &fake{}
	mux := newMux(f, NewWaker(), testTiming())
	assertBody(t, do(t, mux, http.MethodDelete, "/v1/workers/"+workerID, ""), http.StatusNoContent, "")
	assertBody(t, do(t, mux, http.MethodDelete, "/v1/workers/nope", ""), http.StatusNoContent, "")
	if f.deregistered != 1 {
		t.Fatalf("store calls = %d, want 1 (non-uuid id is not forwarded)", f.deregistered)
	}
}

func TestDrain(t *testing.T) {
	t.Run("drains the worker", func(t *testing.T) {
		f := &fake{}
		assertBody(t, do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, "/v1/workers/"+workerID+"/drain", ""), http.StatusNoContent, "")
		if f.drained != 1 {
			t.Fatalf("Drain calls = %d, want 1", f.drained)
		}
	})

	t.Run("unknown worker", func(t *testing.T) {
		rec := do(t, newMux(&fake{err: ErrWorkerNotFound}, NewWaker(), testTiming()), http.MethodPost, "/v1/workers/"+workerID+"/drain", "")
		assertBody(t, rec, http.StatusNotFound, errBody("worker_not_found", "worker not found"))
	})

	t.Run("non-uuid worker id", func(t *testing.T) {
		f := &fake{}
		rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, "/v1/workers/nope/drain", "")
		assertBody(t, rec, http.StatusNotFound, errBody("worker_not_found", "worker not found"))
		if f.drained != 0 {
			t.Fatal("store was called")
		}
	})

	t.Run("a draining worker's poll answers at once", func(t *testing.T) {
		f := &fake{err: ErrWorkerDraining}
		timing := testTiming()
		timing.PollTimeout = 5 * time.Second
		start := time.Now()
		rec := do(t, newMux(f, NewWaker(), timing), http.MethodPost, "/v1/workers/"+workerID+"/poll", "")
		assertBody(t, rec, http.StatusOK, `{"tasks":[]}`)
		if time.Since(start) > time.Second {
			t.Fatalf("poll took %v, want an immediate answer", time.Since(start))
		}
	})
}

func TestEnqueueAndGetTask(t *testing.T) {
	created := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	queued := Task{ID: taskID, State: StateQueued, MaxAttempts: 1, Input: json.RawMessage(`{"who":"cello"}`), CreatedAt: created}
	const queuedBody = `{"id":"` + taskID + `","name":"extract","state":"queued","attempt":0,"maxAttempts":1,"priority":0,"input":{"who":"cello"},"createdAt":"2026-12-04T10:00:00Z"}`

	t.Run("enqueue", func(t *testing.T) {
		f := &fake{task: queued}
		rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, "/v1/tasks", `{"name":"extract","input":{"who":"cello"}}`)
		assertBody(t, rec, http.StatusCreated, queuedBody)
	})

	t.Run("enqueue without input stores null", func(t *testing.T) {
		f := &fake{task: queued}
		assertBody(t, do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, "/v1/tasks", `{"name":"extract"}`), http.StatusCreated, "")
		if got := string(f.enqueuedInput[0]); got != "null" {
			t.Fatalf("input = %q", got)
		}
	})

	t.Run("enqueue is not found unless bare tasks are enabled", func(t *testing.T) {
		f := &fake{task: queued}
		mux := http.NewServeMux()
		Routes(mux, Deps{Registry: f, Queue: f, Waker: NewWaker(), Timing: testTiming(), MaxBodyBytes: 1 << 20, BareTasks: false, Log: slog.New(slog.DiscardHandler)})
		rec := do(t, mux, http.MethodPost, "/v1/tasks", `{"name":"extract"}`)
		assertBody(t, rec, http.StatusNotFound, `{"code":"not_found","error":"not found"}`)
		if len(f.enqueuedInput) != 0 {
			t.Fatal("store was called")
		}
	})

	t.Run("enqueue rejects invalid name", func(t *testing.T) {
		f := &fake{}
		assertBody(t, do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, "/v1/tasks", `{"name":"Bad Name"}`), http.StatusBadRequest, "")
		if len(f.enqueuedInput) != 0 {
			t.Fatal("store was called")
		}
	})

	t.Run("get queued task omits optional fields", func(t *testing.T) {
		f := &fake{task: Task{ID: taskID, Name: "extract", State: StateQueued, MaxAttempts: 1, Input: json.RawMessage(`{"who":"cello"}`), CreatedAt: created}}
		assertBody(t, do(t, newMux(f, NewWaker(), testTiming()), http.MethodGet, "/v1/tasks/"+taskID, ""), http.StatusOK, queuedBody)
	})

	t.Run("get failed task includes error and worker", func(t *testing.T) {
		finished := created.Add(time.Minute)
		f := &fake{task: Task{ID: taskID, Name: "extract", State: StateFailed, Attempt: 3, MaxAttempts: 3, Input: json.RawMessage(`null`), ErrorMessage: "worker lost", CreatedAt: created, FinishedAt: &finished}}
		want := `{"id":"` + taskID + `","name":"extract","state":"failed","attempt":3,"maxAttempts":3,"priority":0,"input":null,"error":{"message":"worker lost"},"createdAt":"2026-12-04T10:00:00Z","finishedAt":"2026-12-04T10:01:00Z"}`
		assertBody(t, do(t, newMux(f, NewWaker(), testTiming()), http.MethodGet, "/v1/tasks/"+taskID, ""), http.StatusOK, want)
	})

	t.Run("get unknown task", func(t *testing.T) {
		rec := do(t, newMux(&fake{err: ErrTaskNotFound}, NewWaker(), testTiming()), http.MethodGet, "/v1/tasks/"+taskID, "")
		assertBody(t, rec, http.StatusNotFound, errBody("task_not_found", "task not found"))
	})

	t.Run("get non-uuid id", func(t *testing.T) {
		rec := do(t, newMux(&fake{}, NewWaker(), testTiming()), http.MethodGet, "/v1/tasks/nope", "")
		assertBody(t, rec, http.StatusNotFound, errBody("task_not_found", "task not found"))
	})
}

func TestTaskMetadata(t *testing.T) {
	created := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	deadline := created.Add(2 * time.Minute)
	zero, three := 0, 3
	stage := Task{
		ID: taskID, Name: "score-user", State: StateAssigned, Attempt: 2, MaxAttempts: 3, Priority: 10, Input: json.RawMessage(`[1]`),
		WorkerID: workerID, CreatedAt: created, AssignedAt: &created, Deadline: &deadline,
		RunID: "0198a3c4-0000-7000-8000-000000000009", Namespace: "cello-dev", Pipeline: "match-scoring",
		StageIndex: &zero, BatchIndex: &zero, BatchCount: &three,
	}
	const meta = `"runId":"0198a3c4-0000-7000-8000-000000000009","namespace":"cello-dev","pipeline":"match-scoring","stage":"score-user","stageIndex":0,"batchIndex":0,"batchCount":3`

	t.Run("poll task of a run stage", func(t *testing.T) {
		f := &fake{claim: func(int) ([]Task, error) { return []Task{stage}, nil }}
		rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, "/v1/workers/"+workerID+"/poll", "")
		want := `{"tasks":[{"id":"` + taskID + `","name":"score-user","input":[1],"attempt":2,"maxAttempts":3,"priority":10,"deadline":"2026-12-04T10:02:00Z",` + meta + `}]}`
		assertBody(t, rec, http.StatusOK, want)
	})

	t.Run("task object of a run stage", func(t *testing.T) {
		f := &fake{task: stage}
		rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodGet, "/v1/tasks/"+taskID, "")
		want := `{"id":"` + taskID + `","name":"score-user","state":"assigned","attempt":2,"maxAttempts":3,"priority":10,"input":[1],"workerId":"` + workerID +
			`","createdAt":"2026-12-04T10:00:00Z","assignedAt":"2026-12-04T10:00:00Z","deadline":"2026-12-04T10:02:00Z",` + meta + `}`
		assertBody(t, rec, http.StatusOK, want)
	})

	t.Run("bare task has only maxAttempts", func(t *testing.T) {
		bare := Task{ID: taskID, Name: "extract", State: StateAssigned, Attempt: 1, MaxAttempts: 1, Input: json.RawMessage(`null`), CreatedAt: created}
		f := &fake{claim: func(int) ([]Task, error) { return []Task{bare}, nil }}
		rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, "/v1/workers/"+workerID+"/poll", "")
		assertBody(t, rec, http.StatusOK, `{"tasks":[{"id":"`+taskID+`","name":"extract","input":null,"attempt":1,"maxAttempts":1,"priority":0}]}`)
	})
}

func TestListWorkers(t *testing.T) {
	at := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	f := &fake{workers: []Worker{
		{ID: workerID, Name: "pod-1", TaskNames: []string{"extract"}, Capacity: 2, ActiveTasks: 2, Lifecycle: LifecycleLongRunning, ProtocolVersion: Protocol11, RegisteredAt: at, LastSeenAt: at},
		{ID: taskID, Name: "pod-2", TaskNames: []string{"enrich"}, Capacity: 1, Lifecycle: LifecycleSingleTask, ProtocolVersion: Protocol10, RegisteredAt: at, LastSeenAt: at},
		{ID: "0198a3c4-0000-7000-8000-000000000003", Name: "pod-3", TaskNames: []string{"extract"}, Capacity: 2, Lifecycle: LifecycleLongRunning, Draining: true, ProtocolVersion: Protocol11, RegisteredAt: at, LastSeenAt: at},
	}}
	want := `{"workers":[` +
		`{"id":"` + workerID + `","name":"pod-1","tasks":["extract"],"capacity":2,"activeTasks":2,"available":false,"lifecycle":"long-running","draining":false,"protocolVersion":"1.1","registeredAt":"2026-12-04T10:00:00Z","lastSeenAt":"2026-12-04T10:00:00Z"},` +
		`{"id":"` + taskID + `","name":"pod-2","tasks":["enrich"],"capacity":1,"activeTasks":0,"available":true,"lifecycle":"single-task","draining":false,"protocolVersion":"1.0","registeredAt":"2026-12-04T10:00:00Z","lastSeenAt":"2026-12-04T10:00:00Z"},` +
		`{"id":"0198a3c4-0000-7000-8000-000000000003","name":"pod-3","tasks":["extract"],"capacity":2,"activeTasks":0,"available":false,"lifecycle":"long-running","draining":true,"protocolVersion":"1.1","registeredAt":"2026-12-04T10:00:00Z","lastSeenAt":"2026-12-04T10:00:00Z"}]}`
	assertBody(t, do(t, newMux(f, NewWaker(), testTiming()), http.MethodGet, "/v1/workers", ""), http.StatusOK, want)

	empty := do(t, newMux(&fake{}, NewWaker(), testTiming()), http.MethodGet, "/v1/workers", "")
	assertBody(t, empty, http.StatusOK, `{"workers":[]}`)
}

func TestListWorkersFilter(t *testing.T) {
	yes, no := true, false
	tests := []struct {
		name  string
		query string
		want  WorkerFilter
	}{
		{"no filter", "", WorkerFilter{}},
		{"empty values are absent", "?taskName=&lifecycle=&available=", WorkerFilter{}},
		{"task name", "?taskName=extract", WorkerFilter{TaskName: "extract"}},
		{"lifecycle", "?lifecycle=single-task", WorkerFilter{Lifecycle: LifecycleSingleTask}},
		{"available", "?available=true", WorkerFilter{Available: &yes}},
		{"unavailable", "?available=false", WorkerFilter{Available: &no}},
		{"all filters", "?taskName=extract&lifecycle=long-running&available=true", WorkerFilter{TaskName: "extract", Lifecycle: LifecycleLongRunning, Available: &yes}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &fake{}
			assertBody(t, do(t, newMux(f, NewWaker(), testTiming()), http.MethodGet, "/v1/workers"+tt.query, ""), http.StatusOK, `{"workers":[]}`)
			if !reflect.DeepEqual(f.filter, tt.want) {
				t.Fatalf("filter = %+v, want %+v", f.filter, tt.want)
			}
		})
	}

	invalid := []struct{ name, query, problem string }{
		{"bad task name", "taskName=Bad_Name", "taskName must be a valid task name"},
		{"unknown lifecycle", "lifecycle=forever", "lifecycle must be long-running or single-task"},
		{"available is not a boolean", "available=maybe", "available must be true or false"},
	}
	for _, tt := range invalid {
		t.Run(tt.name, func(t *testing.T) {
			f := &fake{}
			rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodGet, "/v1/workers?"+tt.query, "")
			assertBody(t, rec, http.StatusBadRequest, errBody("invalid_request", tt.problem))
			if !reflect.DeepEqual(f.filter, WorkerFilter{}) {
				t.Fatal("store was called")
			}
		})
	}
}

func TestStoreErrorIsInternal(t *testing.T) {
	rec := do(t, newMux(&fake{err: errors.New("db down")}, NewWaker(), testTiming()), http.MethodGet, "/v1/workers", "")
	assertBody(t, rec, http.StatusInternalServerError, `{"code":"internal","error":"internal error"}`)
}

func TestPollCountsHeldPollsInFlight(t *testing.T) {
	reg := prometheus.NewRegistry()
	f := &fake{}
	waker := NewWaker()
	mux := http.NewServeMux()
	Routes(mux, Deps{Registry: f, Queue: f, Waker: waker, Timing: Timing{PollTimeout: time.Minute, RecheckInterval: time.Hour},
		MaxBodyBytes: 1 << 20, Metrics: NewMetrics(reg), Log: slog.New(slog.DiscardHandler)})

	done := make(chan *httptest.ResponseRecorder)
	go func() { done <- do(t, mux, http.MethodPost, "/v1/workers/"+workerID+"/poll", "") }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		if v, ok := sample(t, reg, "cello_polls_in_flight", map[string]string{}); ok && v == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("cello_polls_in_flight never reached 1 while a poll was held")
		}
		time.Sleep(5 * time.Millisecond)
	}

	waker.Stop()
	if rec := <-done; rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("poll status = %d, want 503", rec.Code)
	}
	wantSample(t, reg, "cello_polls_in_flight", map[string]string{}, 0)
}

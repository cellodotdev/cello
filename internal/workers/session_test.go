package workers

import (
	"errors"
	"net/http"
	"testing"
)

// credentialRoute is one request of TestWorkerCredentials; touched reports whether the store behind the route was reached.
type credentialRoute struct {
	name, method, path, body string
	touched                  func(*fake) bool
}

func TestWorkerCredentials(t *testing.T) {
	const (
		workerPath = "/v1/workers/" + workerID
		taskPath   = workerPath + "/tasks/" + taskID
	)
	routes := []credentialRoute{
		{"heartbeat", http.MethodPost, workerPath + "/heartbeat", `{"activeTaskIds":[]}`, func(f *fake) bool { return f.heartbeats > 0 }},
		{"poll", http.MethodPost, workerPath + "/poll", ``, func(f *fake) bool { return f.claims > 0 }},
		{"result", http.MethodPost, taskPath + "/result", `{"status":"succeeded"}`, func(f *fake) bool { return len(f.completed) > 0 }},
		{"input", http.MethodGet, taskPath + "/input", ``, func(*fake) bool { return false }},
		{"output", http.MethodPut, taskPath + "/output", `{"r":1}`, func(*fake) bool { return false }},
		{"drain", http.MethodPost, workerPath + "/drain", ``, func(f *fake) bool { return f.drained > 0 }},
		{"deregister", http.MethodDelete, workerPath, ``, func(f *fake) bool { return f.deregistered > 0 }},
	}

	t.Run("a request without a credential is unauthenticated", func(t *testing.T) {
		all := append([]credentialRoute{
			{"register", http.MethodPost, "/v1/workers", `{"name":"p","tasks":["a"]}`, func(f *fake) bool { return len(f.registered) > 0 }},
			{"list", http.MethodGet, "/v1/workers", ``, func(*fake) bool { return false }},
			{"enqueue", http.MethodPost, "/v1/tasks", `{"name":"extract"}`, func(f *fake) bool { return len(f.enqueuedInput) > 0 }},
			{"get task", http.MethodGet, "/v1/tasks/" + taskID, ``, func(*fake) bool { return false }},
		}, routes...)
		for _, tt := range all {
			t.Run(tt.name, func(t *testing.T) {
				f := &fake{}
				rec := doAs(t, newMux(f, NewWaker(), testTiming()), nil, tt.method, tt.path, tt.body)
				assertBody(t, rec, http.StatusUnauthorized, errBody("unauthenticated", "a bearer token is required"))
				if rec.Header().Get("WWW-Authenticate") != "Bearer" {
					t.Errorf("WWW-Authenticate = %q, want Bearer", rec.Header().Get("WWW-Authenticate"))
				}
				if tt.touched(f) {
					t.Error("the store was reached without a credential")
				}
			})
		}
	})

	t.Run("a session of another credential is forbidden", func(t *testing.T) {
		for _, tt := range routes {
			t.Run(tt.name, func(t *testing.T) {
				f := &fake{owner: "pod:someone-else"}
				rec := do(t, newMux(f, NewWaker(), testTiming()), tt.method, tt.path, tt.body)
				assertBody(t, rec, http.StatusForbidden, errBody("forbidden", "the credential is not bound to this worker"))
				if tt.touched(f) {
					t.Error("the store was reached for another credential's session")
				}
			})
		}
	})

	t.Run("a session from before authentication matches no credential", func(t *testing.T) {
		f := &fake{owner: "none"}
		rec := do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, workerPath+"/heartbeat", `{"activeTaskIds":[]}`)
		assertBody(t, rec, http.StatusForbidden, errBody("forbidden", "the credential is not bound to this worker"))
		if f.heartbeats != 0 {
			t.Error("the heartbeat reached the store")
		}
	})

	t.Run("the owner is served", func(t *testing.T) {
		f := &fake{}
		assertBody(t, do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, workerPath+"/heartbeat", `{"activeTaskIds":[]}`), http.StatusOK, "")
		if f.heartbeats != 1 {
			t.Errorf("heartbeats = %d, want 1", f.heartbeats)
		}
	})

	t.Run("an unknown worker keeps its answers", func(t *testing.T) {
		f := &fake{ownerErr: ErrWorkerNotFound}
		mux := newMux(f, NewWaker(), testTiming())
		f.err = ErrWorkerNotFound
		assertBody(t, do(t, mux, http.MethodPost, workerPath+"/heartbeat", `{"activeTaskIds":[]}`), http.StatusNotFound, errBody("worker_not_found", "worker not found"))
		f.err = nil
		assertBody(t, do(t, mux, http.MethodDelete, workerPath, ""), http.StatusNoContent, "")
	})

	t.Run("a failing session lookup is an internal error", func(t *testing.T) {
		f := &fake{ownerErr: errors.New("db down")}
		assertBody(t, do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, workerPath+"/heartbeat", `{"activeTaskIds":[]}`), http.StatusInternalServerError, errBody("internal", "internal error"))
		if f.heartbeats != 0 {
			t.Error("the heartbeat reached the store")
		}
	})
}

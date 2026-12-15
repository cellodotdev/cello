package workers

import (
	"context"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"
)

const (
	taskOfTeamA = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	taskOfTeamB = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
	bareTask    = "cccccccc-cccc-cccc-cccc-cccccccccccc"
)

// isolationFake holds the workers and tasks of two teams and answers like the store: ListWorkers filters by the
// namespace it receives, GetTask looks up by id alone.
type isolationFake struct {
	*fake
	listed []string // namespaces received by ListWorkers
}

func (f *isolationFake) ListWorkers(_ context.Context, filter WorkerFilter) ([]Worker, error) {
	f.listed = append(f.listed, filter.Namespace)
	all := []Worker{
		{ID: workerID, Name: "a", TaskNames: []string{"x"}, Scope: &Scope{Namespace: "team-a", Pipeline: "p"}},
		{ID: workerID, Name: "b", TaskNames: []string{"x"}, Scope: &Scope{Namespace: "team-b", Pipeline: "p"}},
		{ID: workerID, Name: "unscoped", TaskNames: []string{"x"}},
	}
	var out []Worker
	for _, w := range all {
		if filter.Namespace == "" || (w.Scope != nil && w.Scope.Namespace == filter.Namespace) {
			out = append(out, w)
		}
	}
	return out, nil
}

func (f *isolationFake) GetTask(_ context.Context, id string) (Task, error) {
	switch id {
	case taskOfTeamA:
		return Task{ID: id, Name: "x", Namespace: "team-a", Pipeline: "p"}, nil
	case taskOfTeamB:
		return Task{ID: id, Name: "x", Namespace: "team-b", Pipeline: "p"}, nil
	case bareTask:
		return Task{ID: id, Name: "x"}, nil
	}
	return Task{}, ErrTaskNotFound
}

func TestNamespaceIsolation(t *testing.T) {
	scoped := func(namespace string) string {
		return `{"name":"pod","tasks":["x"],"scope":{"namespace":"` + namespace + `","pipeline":"p"}}`
	}
	tests := []struct {
		name         string
		method, path string
		body         string
		want         int
		listed       []string // namespaces ListWorkers must have received
		registered   bool
		enqueued     bool
	}{
		{name: "list workers", method: "GET", path: "/v1/workers", want: 200, listed: []string{"team-a"}},
		{name: "list workers of another namespace", method: "GET", path: "/v1/workers?namespace=team-b", want: 200},
		{name: "task of another namespace", method: "GET", path: "/v1/tasks/" + taskOfTeamB, want: 404},
		{name: "bare task", method: "GET", path: "/v1/tasks/" + bareTask, want: 404},
		{name: "own task", method: "GET", path: "/v1/tasks/" + taskOfTeamA, want: 200},
		{name: "register scoped to another namespace", method: "POST", path: "/v1/workers", body: scoped("team-b"), want: 403},
		{name: "register unscoped", method: "POST", path: "/v1/workers", body: `{"name":"pod","tasks":["x"]}`, want: 403},
		{name: "register scoped to the own namespace", method: "POST", path: "/v1/workers", body: scoped("team-a"), want: 201, registered: true},
		{name: "queue a bare task", method: "POST", path: "/v1/tasks", body: `{"name":"x"}`, want: 403},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &isolationFake{fake: &fake{}}
			mux := http.NewServeMux()
			Routes(mux, Deps{Registry: f, Queue: f, Waker: NewWaker(), Timing: testTiming(), MaxBodyBytes: 1 << 20, BareTasks: true, Log: slog.New(slog.DiscardHandler)})
			rec := doAs(t, mux, &teamPrincipal, tt.method, tt.path, tt.body)

			if rec.Code != tt.want {
				t.Fatalf("status = %d, want %d; body %s", rec.Code, tt.want, rec.Body)
			}
			if rec.Code != http.StatusForbidden && (strings.Contains(rec.Body.String(), "team-b") || strings.Contains(rec.Body.String(), "unscoped")) {
				t.Errorf("the response names another namespace's data: %s", rec.Body)
			}
			if !slices.Equal(f.listed, tt.listed) {
				t.Errorf("ListWorkers received namespaces %q, want %q", f.listed, tt.listed)
			}
			if got := len(f.registered) > 0; got != tt.registered {
				t.Errorf("registered = %v, want %v", got, tt.registered)
			}
			if got := len(f.enqueuedInput) > 0; got != tt.enqueued {
				t.Errorf("enqueued = %v, want %v", got, tt.enqueued)
			}
		})
	}
}

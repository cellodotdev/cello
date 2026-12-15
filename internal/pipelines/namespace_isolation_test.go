package pipelines

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cellodotdev/cello/internal/platform/authn"
)

const (
	runOfTeamA = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	runOfTeamB = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
)

// isolationStore holds the data of two teams and answers like the stores do: lists filter by the namespace they
// receive, run lookups by id do not. It records the namespaces its list calls received and every mutation.
type isolationStore struct {
	pipelines []Pipeline
	runs      []Run

	listed   []string // namespaces received by List, ListRuns and QueueStats
	mutated  []string
	triggers []string
}

func newIsolationStore() *isolationStore {
	started := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	return &isolationStore{
		pipelines: []Pipeline{
			{Namespace: "team-a", Name: "x", Spec: []byte(`{}`), ObservedAt: started},
			{Namespace: "team-b", Name: "x", Spec: []byte(`{}`), ObservedAt: started},
		},
		runs: []Run{
			{ID: runOfTeamA, Namespace: "team-a", Name: "x", State: RunFailed, StartedAt: started},
			{ID: runOfTeamB, Namespace: "team-b", Name: "x", State: RunFailed, StartedAt: started},
		},
	}
}

func (s *isolationStore) List(_ context.Context, namespace string) ([]Pipeline, error) {
	s.listed = append(s.listed, namespace)
	var out []Pipeline
	for _, p := range s.pipelines {
		if namespace == "" || p.Namespace == namespace {
			out = append(out, p)
		}
	}
	return out, nil
}

func (s *isolationStore) GetPipeline(_ context.Context, namespace, name string) (Pipeline, error) {
	for _, p := range s.pipelines {
		if p.Namespace == namespace && p.Name == name {
			return p, nil
		}
	}
	return Pipeline{}, ErrPipelineNotFound
}

func (s *isolationStore) ListRuns(_ context.Context, f RunFilter) ([]Run, bool, error) {
	s.listed = append(s.listed, f.Namespace)
	var out []Run
	for _, r := range s.runs {
		if f.Namespace == "" || r.Namespace == f.Namespace {
			out = append(out, r)
		}
	}
	return out, false, nil
}

func (s *isolationStore) TriggerRun(_ context.Context, namespace, name string, _ TriggerOptions) (Run, bool, error) {
	s.triggers = append(s.triggers, namespace+"/"+name)
	return Run{ID: runOfTeamA, Namespace: namespace, Name: name, State: RunRunning}, true, nil
}

func (s *isolationStore) GetRun(_ context.Context, id string) (Run, error) {
	for _, r := range s.runs {
		if r.ID == id {
			return r, nil
		}
	}
	return Run{}, ErrRunNotFound
}

func (s *isolationStore) CancelRun(ctx context.Context, id string) (Run, bool, error) {
	s.mutated = append(s.mutated, "cancel "+id)
	run, err := s.GetRun(ctx, id)
	return run, false, err
}

func (s *isolationStore) RetryRun(ctx context.Context, id string, _ int, _ string) (Run, error) {
	s.mutated = append(s.mutated, "retry "+id)
	return s.GetRun(ctx, id)
}

func (s *isolationStore) CancelRunTasks(_ context.Context, runID string) error {
	s.mutated = append(s.mutated, "cancel tasks "+runID)
	return nil
}

func (s *isolationStore) RequeueFailedStage(_ context.Context, runID string, _ int, _ string) (int, error) {
	s.mutated = append(s.mutated, "requeue "+runID)
	return 0, nil
}

func (s *isolationStore) StageProgress(context.Context, string, int) (StageProgress, error) {
	return StageProgress{}, nil
}

func (s *isolationStore) StageTaskCounts(context.Context, string) ([]StageTaskCount, error) {
	return nil, nil
}

func (s *isolationStore) ListRunTasks(context.Context, string, RunTaskFilter) ([]RunTask, bool, error) {
	return nil, false, nil
}

func (s *isolationStore) QueueStats(_ context.Context, namespace string) ([]QueueStat, error) {
	s.listed = append(s.listed, namespace)
	if namespace == "team-b" || namespace == "" {
		return []QueueStat{{TaskName: "team-b-task", Queued: 1}}, nil
	}
	return []QueueStat{{TaskName: "x", Queued: 1}}, nil
}

func (s *isolationStore) ListEvents(context.Context, string, int64, int) ([]StoredEvent, bool, error) {
	return nil, false, nil
}

func TestNamespaceIsolation(t *testing.T) {
	teamA := authn.Principal{Username: "system:serviceaccount:team-a:api", Namespace: "team-a", ServiceAccount: "api"}
	tests := []struct {
		name         string
		method, path string
		want         int
		listed       []string // namespaces the store's list calls must have received
		mutated      bool     // whether a run may have been changed or a run triggered
	}{
		{name: "list pipelines", method: "GET", path: "/v1/pipelines", want: 200, listed: []string{"team-a"}},
		{name: "list pipelines of another namespace", method: "GET", path: "/v1/pipelines?namespace=team-b", want: 200},
		{name: "list runs", method: "GET", path: "/v1/runs", want: 200, listed: []string{"team-a"}},
		{name: "list runs of another namespace", method: "GET", path: "/v1/runs?namespace=team-b", want: 200},
		{name: "list queues", method: "GET", path: "/v1/queues", want: 200, listed: []string{"team-a"}},
		{name: "list queues of another namespace", method: "GET", path: "/v1/queues?namespace=team-b", want: 200},
		{name: "pipeline detail of another namespace", method: "GET", path: "/v1/pipelines/team-b/x", want: 403},
		{name: "trigger in another namespace", method: "POST", path: "/v1/pipelines/team-b/x/runs", want: 403},
		{name: "run of another namespace", method: "GET", path: "/v1/runs/" + runOfTeamB, want: 404},
		{name: "events of another namespace's run", method: "GET", path: "/v1/runs/" + runOfTeamB + "/events", want: 404},
		{name: "tasks of another namespace's run", method: "GET", path: "/v1/runs/" + runOfTeamB + "/tasks", want: 404},
		{name: "cancel another namespace's run", method: "POST", path: "/v1/runs/" + runOfTeamB + "/cancel", want: 404},
		{name: "retry another namespace's run", method: "POST", path: "/v1/runs/" + runOfTeamB + "/retry", want: 404},

		{name: "own pipeline detail", method: "GET", path: "/v1/pipelines/team-a/x", want: 200, listed: []string{"team-a"}},
		{name: "own run", method: "GET", path: "/v1/runs/" + runOfTeamA, want: 200},
		{name: "own run's events", method: "GET", path: "/v1/runs/" + runOfTeamA + "/events", want: 200},
		{name: "own run's tasks", method: "GET", path: "/v1/runs/" + runOfTeamA + "/tasks", want: 200},
		{name: "trigger in the own namespace", method: "POST", path: "/v1/pipelines/team-a/x/runs", want: 201, mutated: true},
		{name: "retry own run", method: "POST", path: "/v1/runs/" + runOfTeamA + "/retry", want: 200, mutated: true},
		{name: "cancel own run", method: "POST", path: "/v1/runs/" + runOfTeamA + "/cancel", want: 200, mutated: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := newIsolationStore()
			mux := http.NewServeMux()
			Routes(mux, Deps{
				Pipelines: store, Runs: store, Trigger: store, Control: store, Tasks: store, TaskReader: store, Queues: store, Events: store,
				MaxBodyBytes: 1 << 20, Log: slog.New(slog.DiscardHandler),
			})
			req := httptest.NewRequestWithContext(authn.WithPrincipal(t.Context(), teamA), tt.method, tt.path, strings.NewReader("{}"))
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			if rec.Code != tt.want {
				t.Fatalf("status = %d, want %d; body %s", rec.Code, tt.want, rec.Body)
			}
			// The 403 names the namespace the caller asked for; no answer may carry another namespace's data.
			if rec.Code != http.StatusForbidden && strings.Contains(rec.Body.String(), "team-b") {
				t.Errorf("the response names team-b: %s", rec.Body)
			}
			if !slices.Equal(store.listed, tt.listed) {
				t.Errorf("store list calls received namespaces %q, want %q", store.listed, tt.listed)
			}
			if !tt.mutated && (len(store.mutated) > 0 || len(store.triggers) > 0) {
				t.Errorf("the request changed state: mutations %q, triggers %q", store.mutated, store.triggers)
			}
		})
	}
}

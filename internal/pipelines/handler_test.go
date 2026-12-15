package pipelines

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/cellodotdev/cello/api/v1alpha1"
	"github.com/cellodotdev/cello/internal/platform/authn"
)

// clusterPrincipal is the caller of the requests of these tests: a ServiceAccount that may act in every namespace.
var clusterPrincipal = authn.Principal{
	Username: "system:serviceaccount:cello-dev:default", Namespace: "cello-dev", ServiceAccount: "default", ClusterWide: true,
}

// asCluster returns the context of a request made by clusterPrincipal; the routes are served without the
// authentication middleware, so the tests put the principal in the context themselves.
func asCluster(t *testing.T) context.Context {
	t.Helper()
	return authn.WithPrincipal(t.Context(), clusterPrincipal)
}

type fakeLister struct {
	pipelines []Pipeline
	pipeline  Pipeline // answer of GetPipeline
	err       error

	namespace string    // what List received
	got       [2]string // what GetPipeline received
}

func (f *fakeLister) List(_ context.Context, namespace string) ([]Pipeline, error) {
	f.namespace = namespace
	return f.pipelines, f.err
}

func (f *fakeLister) GetPipeline(_ context.Context, namespace, name string) (Pipeline, error) {
	f.got = [2]string{namespace, name}
	return f.pipeline, f.err
}

type fakeRunLister struct {
	runs []Run
	more bool
	err  error

	filter RunFilter // what ListRuns received
}

func (f *fakeRunLister) ListRuns(_ context.Context, filter RunFilter) ([]Run, bool, error) {
	f.filter = filter
	return f.runs, f.more, f.err
}

type fakeQueueReader struct {
	stats []QueueStat
	err   error
}

func (f *fakeQueueReader) QueueStats(context.Context, string) ([]QueueStat, error) {
	return f.stats, f.err
}

type fakeTaskReader struct {
	counts    []StageTaskCount
	tasks     []RunTask
	more      bool
	countsErr error
	listErr   error

	runID  string
	filter RunTaskFilter // what ListRunTasks received
}

func (f *fakeTaskReader) StageTaskCounts(context.Context, string) ([]StageTaskCount, error) {
	return f.counts, f.countsErr
}

func (f *fakeTaskReader) ListRunTasks(_ context.Context, runID string, filter RunTaskFilter) ([]RunTask, bool, error) {
	f.runID, f.filter = runID, filter
	return f.tasks, f.more, f.listErr
}

type fakeTrigger struct {
	run     Run
	created bool
	err     error

	called                      bool
	namespace, name, input, key string // what TriggerRun received
	priority                    int
	concurrencyKey              string
	inputRef                    string
	options                     TriggerOptions // everything TriggerRun received
}

func (f *fakeTrigger) TriggerRun(_ context.Context, namespace, name string, o TriggerOptions) (Run, bool, error) {
	f.called = true
	f.options = o
	f.namespace, f.name, f.input, f.key, f.priority, f.concurrencyKey, f.inputRef = namespace, name, string(o.Input), o.IdempotencyKey, o.Priority, o.ConcurrencyKey, o.InputRef
	return f.run, f.created, f.err
}

func (f *fakeTrigger) GetRun(context.Context, string) (Run, error) { return f.run, f.err }

func get(t *testing.T, l Lister, runs RunLister, path string) *httptest.ResponseRecorder {
	t.Helper()
	return getWith(t, l, runs, &fakeTrigger{}, path)
}

func getWith(t *testing.T, l Lister, runs RunLister, trigger RunTrigger, path string) *httptest.ResponseRecorder {
	t.Helper()
	return getWithTasks(t, l, runs, trigger, &fakeTaskReader{}, path)
}

func getWithTasks(t *testing.T, l Lister, runs RunLister, trigger RunTrigger, tasks RunTaskReader, path string) *httptest.ResponseRecorder {
	t.Helper()
	mux := http.NewServeMux()
	Routes(mux, Deps{Pipelines: l, Runs: runs, Trigger: trigger, TaskReader: tasks, MaxBodyBytes: 1 << 20, Log: slog.New(slog.DiscardHandler)})
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequestWithContext(asCluster(t), http.MethodGet, path, nil))
	return rec
}

func post(t *testing.T, trigger RunTrigger, path, body string, header http.Header) *httptest.ResponseRecorder {
	t.Helper()
	mux := http.NewServeMux()
	Routes(mux, Deps{Pipelines: &fakeLister{}, Runs: &fakeRunLister{}, Trigger: trigger, MaxBodyBytes: 1 << 20, Log: slog.New(slog.DiscardHandler)})
	req := httptest.NewRequestWithContext(asCluster(t), http.MethodPost, path, strings.NewReader(body))
	for k, v := range header {
		req.Header[k] = v
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func serve(t *testing.T, l Lister) *httptest.ResponseRecorder {
	t.Helper()
	return get(t, l, &fakeRunLister{}, "/v1/pipelines")
}

func serveRuns(t *testing.T, runs RunLister) *httptest.ResponseRecorder {
	t.Helper()
	return get(t, &fakeLister{}, runs, "/v1/runs")
}

func TestListPipelines(t *testing.T) {
	observed := time.Date(2026, 12, 2, 10, 30, 0, 0, time.UTC)
	rec := serve(t, &fakeLister{pipelines: []Pipeline{
		{Namespace: "cello-dev", Name: "hello", Generation: 1, StageCount: 2, ObservedAt: observed},
	}})
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	want := `{"pipelines":[{"namespace":"cello-dev","name":"hello","generation":1,"stageCount":2,"observedAt":"2026-12-02T10:30:00Z"}]}`
	if got := strings.TrimSpace(rec.Body.String()); got != want {
		t.Fatalf("body = %s\nwant   %s", got, want)
	}
}

func TestListPipelinesNamespaceFilter(t *testing.T) {
	l := &fakeLister{}
	if rec := get(t, l, &fakeRunLister{}, "/v1/pipelines?namespace=cello-dev"); rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if l.namespace != "cello-dev" {
		t.Fatalf("List got namespace %q, want cello-dev", l.namespace)
	}
	get(t, l, &fakeRunLister{}, "/v1/pipelines")
	if l.namespace != "" {
		t.Fatalf("List got namespace %q without a filter, want empty", l.namespace)
	}
}

func TestPipelineDetail(t *testing.T) {
	observed := time.Date(2026, 12, 2, 10, 30, 0, 0, time.UTC)
	next := time.Date(2026, 12, 6, 12, 5, 0, 0, time.UTC)
	started := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	pipeline := func(spec string) Pipeline {
		return Pipeline{Namespace: "cello-dev", Name: "hello", Generation: 3, StageCount: 2, Spec: []byte(spec), NextRunAt: &next, ObservedAt: observed,
			Acceptance: Acceptance{Status: "True", Reason: "Recorded", Message: "pipeline recorded by the orchestrator"}}
	}
	const spec = `{"schedule":"*/5 * * * *","stages":[{"name":"fetch","image":"x:1","command":["run","--all"],"fanOut":"PerItem"},{"name":"send","image":"y:1"}]}`
	stages := []v1alpha1.Stage{{Name: "fetch", Image: "x:1"}, {Name: "send", Image: "y:1"}}
	runs := []Run{
		{ID: "r2", Namespace: "cello-dev", Name: "hello", State: RunRunning, Stages: stages, StartedAt: started},
		{ID: "r1", Namespace: "cello-dev", Name: "hello", State: RunSucceeded, Stages: stages, StageIndex: 1, StartedAt: started.Add(-time.Hour), FinishedAt: &started},
	}
	const path = "/v1/pipelines/cello-dev/hello"

	t.Run("returns the stages, schedule, acceptance and recent runs", func(t *testing.T) {
		l := &fakeLister{pipeline: pipeline(spec)}
		rl := &fakeRunLister{runs: runs}
		rec := get(t, l, rl, path)
		want := `{"namespace":"cello-dev","name":"hello","generation":3,"stageCount":2,"observedAt":"2026-12-02T10:30:00Z",` +
			`"schedule":"*/5 * * * *","nextRunAt":"2026-12-06T12:05:00Z","suspended":false,` +
			`"accepted":{"status":"True","reason":"Recorded","message":"pipeline recorded by the orchestrator"},` +
			`"stages":[{"name":"fetch","image":"x:1","command":["run","--all"],"fanOut":"PerItem"},{"name":"send","image":"y:1"}],` +
			`"recentRuns":[` +
			`{"id":"r2","namespace":"cello-dev","pipeline":"hello","state":"running","stage":"fetch","stageIndex":0,"stageCount":2,"failedTasks":0,"priority":0,"startedAt":"2026-12-06T12:00:00Z"},` +
			`{"id":"r1","namespace":"cello-dev","pipeline":"hello","state":"succeeded","stage":"send","stageIndex":1,"stageCount":2,"failedTasks":0,"priority":0,"startedAt":"2026-12-06T11:00:00Z","finishedAt":"2026-12-06T12:00:00Z"}]}`
		if got := strings.TrimSpace(rec.Body.String()); rec.Code != http.StatusOK || got != want {
			t.Fatalf("response = %d %s\nwant         %s", rec.Code, got, want)
		}
		if l.got != [2]string{"cello-dev", "hello"} {
			t.Fatalf("GetPipeline got %v", l.got)
		}
		if wantFilter := (RunFilter{Namespace: "cello-dev", Pipeline: "hello", Limit: 10}); !reflect.DeepEqual(rl.filter, wantFilter) {
			t.Fatalf("ListRuns got %+v, want %+v", rl.filter, wantFilter)
		}
	})

	t.Run("a suspended pipeline without a schedule or runs", func(t *testing.T) {
		p := pipeline(`{"suspend":true,"stages":[{"name":"fetch","image":"x:1"}]}`)
		p.NextRunAt = nil
		p.Acceptance = Acceptance{Status: "False", Reason: "InvalidSchedule", Message: "bad cron"}
		rec := get(t, &fakeLister{pipeline: p}, &fakeRunLister{}, path)
		want := `{"namespace":"cello-dev","name":"hello","generation":3,"stageCount":2,"observedAt":"2026-12-02T10:30:00Z",` +
			`"suspended":true,"accepted":{"status":"False","reason":"InvalidSchedule","message":"bad cron"},` +
			`"stages":[{"name":"fetch","image":"x:1"}],"recentRuns":[]}`
		if got := strings.TrimSpace(rec.Body.String()); rec.Code != http.StatusOK || got != want {
			t.Fatalf("response = %d %s\nwant         %s", rec.Code, got, want)
		}
	})

	t.Run("unknown pipeline", func(t *testing.T) {
		rl := &fakeRunLister{}
		rec := get(t, &fakeLister{err: ErrPipelineNotFound}, rl, "/v1/pipelines/nope/nope")
		if got := strings.TrimSpace(rec.Body.String()); rec.Code != http.StatusNotFound || got != `{"code":"pipeline_not_found","error":"pipeline not found"}` {
			t.Fatalf("response = %d %s", rec.Code, got)
		}
		if !reflect.DeepEqual(rl.filter, RunFilter{}) {
			t.Fatal("runs were listed for an unknown pipeline")
		}
	})

	t.Run("store errors", func(t *testing.T) {
		boom := errors.New("db down")
		for name, c := range map[string]struct {
			l  *fakeLister
			rl *fakeRunLister
		}{
			"pipeline":     {&fakeLister{err: boom}, &fakeRunLister{}},
			"runs":         {&fakeLister{pipeline: pipeline(spec)}, &fakeRunLister{err: boom}},
			"corrupt spec": {&fakeLister{pipeline: pipeline(`{`)}, &fakeRunLister{}},
		} {
			if rec := get(t, c.l, c.rl, path); rec.Code != http.StatusInternalServerError {
				t.Fatalf("%s: status = %d, want 500", name, rec.Code)
			}
		}
	})
}

func TestListPipelinesEmpty(t *testing.T) {
	rec := serve(t, &fakeLister{})
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if got := strings.TrimSpace(rec.Body.String()); got != `{"pipelines":[]}` {
		t.Fatalf("body = %s", got)
	}
}

func TestListPipelinesStoreError(t *testing.T) {
	rec := serve(t, &fakeLister{err: errors.New("db down")})
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d", rec.Code)
	}
	if got := strings.TrimSpace(rec.Body.String()); got != `{"code":"internal","error":"internal error"}` {
		t.Fatalf("body = %s", got)
	}
}

func TestListRuns(t *testing.T) {
	stages := []v1alpha1.Stage{{Name: "fetch-products", Image: "x"}, {Name: "extract-prices", Image: "x"}}
	scheduled := time.Date(2026, 12, 5, 12, 3, 0, 0, time.UTC)
	started := scheduled.Add(time.Second)
	finished := started.Add(10 * time.Second)
	rec := serveRuns(t, &fakeRunLister{runs: []Run{
		{ID: "r2", Namespace: "cello-dev", Name: "product-discovery", State: RunRunning, Stages: stages, StageIndex: 1, Priority: 10,
			ScheduledAt: ptr(scheduled.Add(3 * time.Minute)), StartedAt: started.Add(3 * time.Minute)},
		{ID: "r1", Namespace: "cello-dev", Name: "product-discovery", State: RunFailed, Stages: stages, StageIndex: 1,
			ErrorMessage: "stage extract-prices: boom", FailedTasks: 3, ScheduledAt: &scheduled, StartedAt: started, FinishedAt: &finished},
	}})
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	want := `{"runs":[` +
		`{"id":"r2","namespace":"cello-dev","pipeline":"product-discovery","state":"running","stage":"extract-prices","stageIndex":1,"stageCount":2,"failedTasks":0,"priority":10,"scheduledAt":"2026-12-05T12:06:00Z","startedAt":"2026-12-05T12:06:01Z"},` +
		`{"id":"r1","namespace":"cello-dev","pipeline":"product-discovery","state":"failed","stage":"extract-prices","stageIndex":1,"stageCount":2,"error":"stage extract-prices: boom","failedTasks":3,"priority":0,"scheduledAt":"2026-12-05T12:03:00Z","startedAt":"2026-12-05T12:03:01Z","finishedAt":"2026-12-05T12:03:11Z"}]}`
	if got := strings.TrimSpace(rec.Body.String()); got != want {
		t.Fatalf("body = %s\nwant   %s", got, want)
	}
}

func TestListRunsEmpty(t *testing.T) {
	rec := serveRuns(t, &fakeRunLister{})
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if got := strings.TrimSpace(rec.Body.String()); got != `{"runs":[]}` {
		t.Fatalf("body = %s", got)
	}
}

func TestListRunsStoreError(t *testing.T) {
	rec := serveRuns(t, &fakeRunLister{err: errors.New("db down")})
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d", rec.Code)
	}
	if got := strings.TrimSpace(rec.Body.String()); got != `{"code":"internal","error":"internal error"}` {
		t.Fatalf("body = %s", got)
	}
}

func TestListRunsFilter(t *testing.T) {
	after := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	before := time.Date(2026, 12, 2, 0, 0, 0, 0, time.FixedZone("", 3600))
	cursorTime := time.Date(2026, 12, 5, 12, 0, 0, 123456000, time.UTC)
	const cursorID = "11111111-1111-1111-1111-111111111111"
	cursor := encodeCursor(runCursor{StartedAt: cursorTime, ID: cursorID})

	tests := []struct {
		name  string
		query string
		want  RunFilter
	}{
		{"no parameters", "", RunFilter{Limit: 50}},
		{"empty values are absent", "?namespace=&pipeline=&state=&limit=&cursor=", RunFilter{Limit: 50}},
		{"unknown parameters are ignored", "?color=red", RunFilter{Limit: 50}},
		{"every parameter", "?namespace=cello-dev&pipeline=hello&state=failed&limit=200&startedAfter=2026-12-01T00:00:00Z&startedBefore=2026-12-02T00:00:00%2B01:00&cursor=" + cursor,
			RunFilter{Namespace: "cello-dev", Pipeline: "hello", State: "failed", Limit: 200, StartedAfter: &after, StartedBefore: &before,
				Before: &RunPosition{StartedAt: cursorTime, ID: cursorID}}},
		{"cancelled is a state", "?state=cancelled&limit=1", RunFilter{State: "cancelled", Limit: 1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runs := &fakeRunLister{}
			rec := get(t, &fakeLister{}, runs, "/v1/runs"+tt.query)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d: %s", rec.Code, rec.Body)
			}
			if !reflect.DeepEqual(runs.filter, tt.want) {
				t.Fatalf("filter = %+v\nwant     %+v", runs.filter, tt.want)
			}
		})
	}
}

func TestListRunsNextCursor(t *testing.T) {
	const id = "11111111-1111-1111-1111-111111111111"
	started := time.Date(2026, 12, 5, 12, 0, 0, 123456000, time.UTC)
	runs := []Run{
		{ID: "22222222-2222-2222-2222-222222222222", Namespace: "n", Name: "p", State: RunRunning, StartedAt: started.Add(time.Second)},
		{ID: id, Namespace: "n", Name: "p", State: RunRunning, StartedAt: started},
	}

	rec := serveRuns(t, &fakeRunLister{runs: runs, more: true})
	var body struct {
		NextCursor string `json:"nextCursor"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body.NextCursor == "" {
		t.Fatalf("body = %s, want a nextCursor", rec.Body)
	}
	pos, err := runPosition(body.NextCursor)
	if err != nil || pos.ID != id || !pos.StartedAt.Equal(started) {
		t.Fatalf("cursor = %+v (%v), want the last run %s at %s", pos, err, id, started)
	}

	if rec := serveRuns(t, &fakeRunLister{runs: runs}); strings.Contains(rec.Body.String(), "nextCursor") {
		t.Fatalf("body = %s, want no nextCursor on the last page", rec.Body)
	}
}

// rawCursor is a cursor value the API never issued: URL-safe base64 of arbitrary text.
func rawCursor(text string) string { return base64.RawURLEncoding.EncodeToString([]byte(text)) }

func TestListRunsInvalidQuery(t *testing.T) {
	tests := []struct{ name, query, problem string }{
		{"unknown state", "state=bogus", "state must be running, succeeded, failed or cancelled"},
		{"limit zero", "limit=0", "limit must be an integer between 1 and 200"},
		{"limit above maximum", "limit=201", "limit must be an integer between 1 and 200"},
		{"limit not a number", "limit=x", "limit must be an integer between 1 and 200"},
		{"cursor not base64", "cursor=!!", "cursor is not valid"},
		{"cursor without position", "cursor=" + encodeCursor(struct{}{}), "cursor is not valid"},
		{"cursor with unknown field", "cursor=" + encodeCursor(map[string]string{"x": "y"}), "cursor is not valid"},
		{"cursor with a bad id", "cursor=" + encodeCursor(runCursor{StartedAt: time.Now(), ID: "r1"}), "cursor is not valid"},
		{"cursor with trailing data", "cursor=" + rawCursor(`{"s":"2026-12-05T12:00:00Z","i":"11111111-1111-1111-1111-111111111111"}x`), "cursor is not valid"},
		{"null cursor", "cursor=" + rawCursor(`null`), "cursor is not valid"},
		{"startedAfter not a timestamp", "startedAfter=yesterday", "startedAfter must be an RFC 3339 timestamp"},
		{"startedBefore without zone", "startedBefore=2026-12-01T00:00:00", "startedBefore must be an RFC 3339 timestamp"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runs := &fakeRunLister{}
			rec := get(t, &fakeLister{}, runs, "/v1/runs?"+tt.query)
			want := `{"code":"invalid_request","error":"` + tt.problem + `"}`
			if rec.Code != http.StatusBadRequest || strings.TrimSpace(rec.Body.String()) != want {
				t.Fatalf("response = %d %s, want 400 %s", rec.Code, rec.Body, want)
			}
			if !reflect.DeepEqual(runs.filter, RunFilter{}) {
				t.Fatalf("store was called with %+v", runs.filter)
			}
		})
	}
}

const emailRunPath = "/v1/pipelines/cello-dev/customer-email/runs"

func emailRun() Run {
	return Run{
		ID: "r1", Namespace: "cello-dev", Name: "customer-email", State: RunRunning,
		Stages:    []v1alpha1.Stage{{Name: "fetch-template", Image: "x"}, {Name: "send-email", Image: "x"}},
		StartedAt: time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC),
	}
}

const emailRunJSON = `{"id":"r1","namespace":"cello-dev","pipeline":"customer-email","state":"running","stage":"fetch-template","stageIndex":0,"stageCount":2,"failedTasks":0,"priority":0,"startedAt":"2026-12-05T12:00:00Z"}`

func TestTriggerRun(t *testing.T) {
	tests := []struct {
		name      string
		body      string
		header    http.Header
		trigger   *fakeTrigger
		status    int
		wantBody  string // exact response body; empty: only the status is checked
		wantInput string
		wantKey   string
		wantPrio  int
		wantConc  string
		noCall    bool
	}{
		{
			name:      "starts a run",
			body:      `{"input":{"template":"welcome","email":"ada@example.com"}}`,
			header:    http.Header{"Idempotency-Key": {"k1"}},
			trigger:   &fakeTrigger{run: emailRun(), created: true},
			status:    http.StatusCreated,
			wantBody:  emailRunJSON,
			wantInput: `{"template":"welcome","email":"ada@example.com"}`,
			wantKey:   "k1",
		},
		{
			name:      "empty body",
			trigger:   &fakeTrigger{run: emailRun(), created: true},
			status:    http.StatusCreated,
			wantInput: "null",
		},
		{
			name:      "existing run for key",
			body:      `{"input":1}`,
			header:    http.Header{"Idempotency-Key": {"k1"}},
			trigger:   &fakeTrigger{run: emailRun()},
			status:    http.StatusOK,
			wantBody:  emailRunJSON,
			wantInput: "1",
			wantKey:   "k1",
		},
		{
			name:      "unknown pipeline",
			trigger:   &fakeTrigger{err: ErrPipelineNotFound},
			status:    http.StatusNotFound,
			wantBody:  `{"code":"pipeline_not_found","error":"pipeline not found"}`,
			wantInput: "null",
		},
		{
			name:      "suspended pipeline",
			trigger:   &fakeTrigger{err: ErrPipelineSuspended},
			status:    http.StatusConflict,
			wantBody:  `{"code":"pipeline_suspended","error":"pipeline is suspended"}`,
			wantInput: "null",
		},
		{
			name:     "bad JSON",
			body:     `{`,
			trigger:  &fakeTrigger{},
			status:   http.StatusBadRequest,
			wantBody: `{"code":"invalid_request","error":"request body is not valid JSON for this endpoint"}`,
			noCall:   true,
		},
		{
			name:      "priority is passed on",
			body:      `{"input":1,"priority":10}`,
			trigger:   &fakeTrigger{run: emailRun(), created: true},
			status:    http.StatusCreated,
			wantInput: "1",
			wantPrio:  10,
		},
		{
			name:      "negative priority",
			body:      `{"priority":-100}`,
			trigger:   &fakeTrigger{run: emailRun(), created: true},
			status:    http.StatusCreated,
			wantInput: "null",
			wantPrio:  -100,
		},
		{
			name:      "null priority is the default",
			body:      `{"priority":null}`,
			trigger:   &fakeTrigger{run: emailRun(), created: true},
			status:    http.StatusCreated,
			wantInput: "null",
		},
		{
			name:     "priority above 100",
			body:     `{"priority":101}`,
			trigger:  &fakeTrigger{},
			status:   http.StatusBadRequest,
			wantBody: `{"code":"invalid_request","error":"priority must be an integer between -100 and 100"}`,
			noCall:   true,
		},
		{
			name:     "priority below -100",
			body:     `{"priority":-101}`,
			trigger:  &fakeTrigger{},
			status:   http.StatusBadRequest,
			wantBody: `{"code":"invalid_request","error":"priority must be an integer between -100 and 100"}`,
			noCall:   true,
		},
		{
			name:     "fractional priority",
			body:     `{"priority":1.5}`,
			trigger:  &fakeTrigger{},
			status:   http.StatusBadRequest,
			wantBody: `{"code":"invalid_request","error":"priority must be an integer between -100 and 100"}`,
			noCall:   true,
		},
		{
			name:     "string priority",
			body:     `{"priority":"high"}`,
			trigger:  &fakeTrigger{},
			status:   http.StatusBadRequest,
			wantBody: `{"code":"invalid_request","error":"priority must be an integer between -100 and 100"}`,
			noCall:   true,
		},
		{
			name:      "concurrency key is passed on",
			body:      `{"input":1}`,
			header:    http.Header{"Concurrency-Key": {"user-42"}},
			trigger:   &fakeTrigger{run: emailRun()},
			status:    http.StatusOK,
			wantBody:  emailRunJSON,
			wantInput: "1",
			wantConc:  "user-42",
		},
		{
			name:     "concurrency key too long",
			header:   http.Header{"Concurrency-Key": {strings.Repeat("k", 256)}},
			trigger:  &fakeTrigger{},
			status:   http.StatusBadRequest,
			wantBody: `{"code":"invalid_request","error":"Concurrency-Key must be at most 255 characters"}`,
			noCall:   true,
		},
		{
			name:     "key too long",
			header:   http.Header{"Idempotency-Key": {strings.Repeat("k", 256)}},
			trigger:  &fakeTrigger{},
			status:   http.StatusBadRequest,
			wantBody: `{"code":"invalid_request","error":"Idempotency-Key must be at most 255 characters"}`,
			noCall:   true,
		},
		{
			name:     "body too large",
			body:     `{"input":"` + strings.Repeat("a", 1<<20) + `"}`,
			trigger:  &fakeTrigger{},
			status:   http.StatusRequestEntityTooLarge,
			wantBody: `{"code":"payload_too_large","error":"request body too large"}`,
			noCall:   true,
		},
		{
			name:      "store error",
			trigger:   &fakeTrigger{err: errors.New("db down")},
			status:    http.StatusInternalServerError,
			wantBody:  `{"code":"internal","error":"internal error"}`,
			wantInput: "null",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := post(t, tt.trigger, emailRunPath, tt.body, tt.header)
			if rec.Code != tt.status {
				t.Fatalf("status = %d, want %d; body %s", rec.Code, tt.status, rec.Body)
			}
			if got := strings.TrimSpace(rec.Body.String()); tt.wantBody != "" && got != tt.wantBody {
				t.Fatalf("body = %s\nwant   %s", got, tt.wantBody)
			}
			if tt.noCall {
				if tt.trigger.called {
					t.Fatal("TriggerRun was called")
				}
				return
			}
			f := tt.trigger
			if f.namespace != "cello-dev" || f.name != "customer-email" || f.input != tt.wantInput || f.key != tt.wantKey || f.priority != tt.wantPrio || f.concurrencyKey != tt.wantConc {
				t.Fatalf("TriggerRun got (%q, %q, %s, %q, priority %d), want (cello-dev, customer-email, %s, %q, priority %d)",
					f.namespace, f.name, f.input, f.key, f.priority, tt.wantInput, tt.wantKey, tt.wantPrio)
			}
		})
	}
}

const emailRunDetailJSON = `{"id":"r1","namespace":"cello-dev","pipeline":"customer-email","state":"running","stage":"fetch-template","stageIndex":0,"stageCount":2,"failedTasks":0,"priority":0,"startedAt":"2026-12-05T12:00:00Z",` +
	`"stages":[{"index":0,"name":"fetch-template","total":0,"tasks":{"queued":0,"assigned":0,"succeeded":0,"failed":0,"cancelled":0}},` +
	`{"index":1,"name":"send-email","total":0,"tasks":{"queued":0,"assigned":0,"succeeded":0,"failed":0,"cancelled":0}}]}`

func TestGetRunStageCounts(t *testing.T) {
	const id = "11111111-1111-1111-1111-111111111111"
	reader := &fakeTaskReader{counts: []StageTaskCount{
		{StageIndex: 0, State: "failed", Count: 1},
		{StageIndex: 0, State: "succeeded", Count: 3},
		{StageIndex: 7, State: "queued", Count: 9}, // a stage the run does not have is ignored
	}}
	rec := getWithTasks(t, &fakeLister{}, &fakeRunLister{}, &fakeTrigger{run: emailRun()}, reader, "/v1/runs/"+id)
	want := `"stages":[{"index":0,"name":"fetch-template","total":4,"tasks":{"queued":0,"assigned":0,"succeeded":3,"failed":1,"cancelled":0}},` +
		`{"index":1,"name":"send-email","total":0,"tasks":{"queued":0,"assigned":0,"succeeded":0,"failed":0,"cancelled":0}}]}`
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), want) {
		t.Fatalf("response = %d %s, want it to contain %s", rec.Code, rec.Body, want)
	}

	rec = getWithTasks(t, &fakeLister{}, &fakeRunLister{}, &fakeTrigger{run: emailRun()}, &fakeTaskReader{countsErr: errors.New("db down")}, "/v1/runs/"+id)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500 when the counts fail", rec.Code)
	}
}

func TestListRunTasks(t *testing.T) {
	const id = "11111111-1111-1111-1111-111111111111"
	const path = "/v1/runs/" + id + "/tasks"
	run := emailRun()
	run.ID = id
	assigned := time.Date(2026, 12, 5, 12, 0, 1, 0, time.UTC)
	finished := assigned.Add(time.Second)
	tasks := []RunTask{
		{ID: "22222222-2222-2222-2222-222222222222", Name: "fetch-template", State: "failed", Attempt: 2, StageIndex: 0, BatchIndex: 0,
			WorkerID: "33333333-3333-3333-3333-333333333333", AssignedAt: &assigned, FinishedAt: &finished, ErrorMessage: "boom"},
		{ID: "44444444-4444-4444-4444-444444444444", Name: "fetch-template", State: "queued", StageIndex: 0, BatchIndex: 1},
	}

	t.Run("lists tasks without payloads", func(t *testing.T) {
		reader := &fakeTaskReader{tasks: tasks}
		rec := getWithTasks(t, &fakeLister{}, &fakeRunLister{}, &fakeTrigger{run: run}, reader, path)
		want := `{"tasks":[` +
			`{"id":"22222222-2222-2222-2222-222222222222","name":"fetch-template","stageIndex":0,"batchIndex":0,"state":"failed","attempt":2,"workerId":"33333333-3333-3333-3333-333333333333","assignedAt":"2026-12-05T12:00:01Z","finishedAt":"2026-12-05T12:00:02Z","error":{"message":"boom"}},` +
			`{"id":"44444444-4444-4444-4444-444444444444","name":"fetch-template","stageIndex":0,"batchIndex":1,"state":"queued","attempt":0}]}`
		if got := strings.TrimSpace(rec.Body.String()); rec.Code != http.StatusOK || got != want {
			t.Fatalf("response = %d %s\nwant         %s", rec.Code, got, want)
		}
		if strings.Contains(rec.Body.String(), `"input"`) || strings.Contains(rec.Body.String(), `"output"`) {
			t.Fatalf("body carries a payload: %s", rec.Body)
		}
		if reader.runID != id || !reflect.DeepEqual(reader.filter, RunTaskFilter{Limit: 100}) {
			t.Fatalf("ListRunTasks got %s, %+v", reader.runID, reader.filter)
		}
	})

	t.Run("filters pass through and more issues a cursor", func(t *testing.T) {
		cursor := encodeCursor(taskCursor{StageIndex: 1, BatchIndex: 40})
		reader := &fakeTaskReader{tasks: tasks, more: true}
		rec := getWithTasks(t, &fakeLister{}, &fakeRunLister{}, &fakeTrigger{run: run}, reader, path+"?stageIndex=1&state=failed&limit=500&cursor="+cursor)
		want := RunTaskFilter{StageIndex: ptr(1), State: "failed", Limit: 500, After: &TaskPosition{StageIndex: 1, BatchIndex: 40}}
		if rec.Code != http.StatusOK || !reflect.DeepEqual(reader.filter, want) {
			t.Fatalf("response = %d %s, filter %+v, want %+v", rec.Code, rec.Body, reader.filter, want)
		}
		var body struct {
			NextCursor string `json:"nextCursor"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		var next taskCursor
		if err := decodeCursor(body.NextCursor, &next); err != nil || next != (taskCursor{StageIndex: 0, BatchIndex: 1}) {
			t.Fatalf("nextCursor = %q (%+v, %v), want the last task's position", body.NextCursor, next, err)
		}
	})

	t.Run("an empty page has no cursor", func(t *testing.T) {
		rec := getWithTasks(t, &fakeLister{}, &fakeRunLister{}, &fakeTrigger{run: run}, &fakeTaskReader{}, path)
		if got := strings.TrimSpace(rec.Body.String()); got != `{"tasks":[]}` {
			t.Fatalf("body = %s", got)
		}
	})

	t.Run("unknown run", func(t *testing.T) {
		reader := &fakeTaskReader{}
		rec := getWithTasks(t, &fakeLister{}, &fakeRunLister{}, &fakeTrigger{err: ErrRunNotFound}, reader, path)
		if got := strings.TrimSpace(rec.Body.String()); rec.Code != http.StatusNotFound || got != `{"code":"run_not_found","error":"run not found"}` {
			t.Fatalf("response = %d %s", rec.Code, got)
		}
		if reader.runID != "" {
			t.Fatal("tasks were read for an unknown run")
		}
	})

	t.Run("non-UUID id", func(t *testing.T) {
		rec := getWithTasks(t, &fakeLister{}, &fakeRunLister{}, &fakeTrigger{run: run}, &fakeTaskReader{}, "/v1/runs/abc/tasks")
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d", rec.Code)
		}
	})

	t.Run("store errors", func(t *testing.T) {
		boom := errors.New("db down")
		for name, c := range map[string]struct {
			trigger *fakeTrigger
			reader  *fakeTaskReader
		}{
			"get run": {&fakeTrigger{err: boom}, &fakeTaskReader{}},
			"list":    {&fakeTrigger{run: run}, &fakeTaskReader{listErr: boom}},
		} {
			rec := getWithTasks(t, &fakeLister{}, &fakeRunLister{}, c.trigger, c.reader, path)
			if rec.Code != http.StatusInternalServerError {
				t.Fatalf("%s: status = %d", name, rec.Code)
			}
		}
	})

	invalid := []struct{ name, query, problem string }{
		{"negative stageIndex", "stageIndex=-1", "stageIndex must be a non-negative integer"},
		{"stageIndex not a number", "stageIndex=x", "stageIndex must be a non-negative integer"},
		{"unknown state", "state=done", "state must be queued, assigned, succeeded, failed or cancelled"},
		{"limit zero", "limit=0", "limit must be an integer between 1 and 500"},
		{"limit above maximum", "limit=501", "limit must be an integer between 1 and 500"},
		{"cursor not base64", "cursor=!!", "cursor is not valid"},
		{"cursor with a negative position", "cursor=" + encodeCursor(taskCursor{StageIndex: -1}), "cursor is not valid"},
		{"cursor of another list", "cursor=" + encodeCursor(runCursor{StartedAt: time.Now(), ID: "x"}), "cursor is not valid"},
		{"cursor without a position", "cursor=" + rawCursor(`{}`), "cursor is not valid"},
		{"null cursor", "cursor=" + rawCursor(`null`), "cursor is not valid"},
		{"cursor with trailing data", "cursor=" + rawCursor(`{"s":1,"b":2}x`), "cursor is not valid"},
		{"cursor past the integer columns", "cursor=" + encodeCursor(taskCursor{StageIndex: 1 << 31}), "cursor is not valid"},
		{"stageIndex past the integer column", "stageIndex=3000000000", "stageIndex must be a non-negative integer"},
	}
	for _, tt := range invalid {
		t.Run(tt.name, func(t *testing.T) {
			reader := &fakeTaskReader{}
			rec := getWithTasks(t, &fakeLister{}, &fakeRunLister{}, &fakeTrigger{run: run}, reader, path+"?"+tt.query)
			want := `{"code":"invalid_request","error":"` + tt.problem + `"}`
			if got := strings.TrimSpace(rec.Body.String()); rec.Code != http.StatusBadRequest || got != want {
				t.Fatalf("response = %d %s, want 400 %s", rec.Code, got, want)
			}
			if reader.runID != "" {
				t.Fatal("tasks were read for an invalid query")
			}
		})
	}
}

func TestListQueues(t *testing.T) {
	get := func(q QueueReader) *httptest.ResponseRecorder {
		mux := http.NewServeMux()
		Routes(mux, Deps{Queues: q, Log: slog.New(slog.DiscardHandler)})
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequestWithContext(asCluster(t), http.MethodGet, "/v1/queues", nil))
		return rec
	}

	t.Run("one entry per task name", func(t *testing.T) {
		rec := get(&fakeQueueReader{stats: []QueueStat{
			{TaskName: "enrich", Queued: 3, Assigned: 1, OldestQueuedAge: 90*time.Second + 500*time.Millisecond, Workers: 2, Capacity: 4},
			{TaskName: "send", Workers: 1, Capacity: 1},
		}})
		want := `{"queues":[` +
			`{"taskName":"enrich","queued":3,"assigned":1,"oldestQueuedAgeSeconds":90.5,"workers":2,"capacity":4},` +
			`{"taskName":"send","queued":0,"assigned":0,"oldestQueuedAgeSeconds":0,"workers":1,"capacity":1}]}`
		if got := strings.TrimSpace(rec.Body.String()); rec.Code != http.StatusOK || got != want {
			t.Fatalf("response = %d %s\nwant         %s", rec.Code, got, want)
		}
	})

	t.Run("no queues is an empty list", func(t *testing.T) {
		rec := get(&fakeQueueReader{})
		if got := strings.TrimSpace(rec.Body.String()); rec.Code != http.StatusOK || got != `{"queues":[]}` {
			t.Fatalf("response = %d %s", rec.Code, got)
		}
	})

	t.Run("store error", func(t *testing.T) {
		rec := get(&fakeQueueReader{err: errors.New("db down")})
		if got := strings.TrimSpace(rec.Body.String()); rec.Code != http.StatusInternalServerError || got != `{"code":"internal","error":"internal error"}` {
			t.Fatalf("response = %d %s", rec.Code, got)
		}
	})
}

func TestGetRun(t *testing.T) {
	const id = "11111111-1111-1111-1111-111111111111"
	tests := []struct {
		name     string
		path     string
		trigger  *fakeTrigger
		status   int
		wantBody string
	}{
		{"get run", "/v1/runs/" + id, &fakeTrigger{run: emailRun()}, http.StatusOK, emailRunDetailJSON},
		{"get unknown run", "/v1/runs/" + id, &fakeTrigger{err: ErrRunNotFound}, http.StatusNotFound,
			`{"code":"run_not_found","error":"run not found"}`},
		{"get non-UUID", "/v1/runs/abc", &fakeTrigger{run: emailRun()}, http.StatusNotFound,
			`{"code":"run_not_found","error":"run not found"}`},
		{"store error", "/v1/runs/" + id, &fakeTrigger{err: errors.New("db down")}, http.StatusInternalServerError,
			`{"code":"internal","error":"internal error"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := getWith(t, &fakeLister{}, &fakeRunLister{}, tt.trigger, tt.path)
			if rec.Code != tt.status {
				t.Fatalf("status = %d, want %d", rec.Code, tt.status)
			}
			if got := strings.TrimSpace(rec.Body.String()); got != tt.wantBody {
				t.Fatalf("body = %s\nwant   %s", got, tt.wantBody)
			}
		})
	}
}

type fakeControl struct {
	run       Run
	cancelled bool
	err       error
	retryErr  error
}

func (f fakeControl) CancelRun(context.Context, string) (Run, bool, error) {
	return f.run, f.cancelled, f.err
}

func (f fakeControl) RetryRun(context.Context, string, int, string) (Run, error) {
	return f.run, f.retryErr
}

type fakeRunTasks struct {
	calls        []string // runs whose tasks were cancelled
	err          error
	requeues     []int // stage indexes of RequeueFailedStage calls
	requeueCount int   // failed tasks RequeueFailedStage reports
	requeueErr   error
	progress     StageProgress
	progressErr  error
}

func (f *fakeRunTasks) CancelRunTasks(_ context.Context, runID string) error {
	f.calls = append(f.calls, runID)
	return f.err
}

func (f *fakeRunTasks) RequeueFailedStage(_ context.Context, _ string, stageIndex int, _ string) (int, error) {
	f.requeues = append(f.requeues, stageIndex)
	return f.requeueCount, f.requeueErr
}

func (f *fakeRunTasks) StageProgress(context.Context, string, int) (StageProgress, error) {
	return f.progress, f.progressErr
}

func TestRetryRun(t *testing.T) {
	const id = "11111111-1111-1111-1111-111111111111"
	path := "/v1/runs/" + id + "/retry"
	failedRun := emailRun()
	failedRun.State = RunFailed
	failedRun.StageIndex = 1
	runningRun := emailRun()
	runningRun.StageIndex = 1
	tests := []struct {
		name        string
		path        string
		trigger     *fakeTrigger
		control     fakeControl
		tasks       *fakeRunTasks
		status      int
		wantBody    string
		wantRequeue []int
		wantCancel  int
	}{
		{
			name: "retries the failed stage", path: path,
			trigger: &fakeTrigger{run: failedRun}, control: fakeControl{run: runningRun}, tasks: &fakeRunTasks{requeueCount: 2},
			status: http.StatusOK, wantBody: `"state":"running"`, wantRequeue: []int{1},
		},
		{
			name: "run that is not failed", path: path,
			trigger: &fakeTrigger{run: emailRun()}, control: fakeControl{}, tasks: &fakeRunTasks{},
			status: http.StatusConflict, wantBody: `{"code":"run_not_failed","error":"only failed runs can be retried"}`,
		},
		{
			name: "unknown run", path: path,
			trigger: &fakeTrigger{err: ErrRunNotFound}, control: fakeControl{}, tasks: &fakeRunTasks{},
			status: http.StatusNotFound, wantBody: `"code":"run_not_found"`,
		},
		{
			name: "non-UUID", path: "/v1/runs/abc/retry",
			trigger: &fakeTrigger{run: failedRun}, control: fakeControl{}, tasks: &fakeRunTasks{},
			status: http.StatusNotFound, wantBody: `"code":"run_not_found"`,
		},
		{
			name: "concurrency key taken: tasks are taken back", path: path,
			trigger: &fakeTrigger{run: failedRun}, control: fakeControl{retryErr: ErrConcurrencyKeyActive}, tasks: &fakeRunTasks{},
			status: http.StatusConflict, wantBody: `{"code":"concurrency_key_active","error":"another run with the same concurrency key is running"}`,
			wantRequeue: []int{1}, wantCancel: 1,
		},
		{
			name: "lost a race to another retry", path: path,
			trigger: &fakeTrigger{run: failedRun}, control: fakeControl{retryErr: ErrRunNotFailed}, tasks: &fakeRunTasks{},
			status: http.StatusConflict, wantBody: `"code":"run_not_failed"`, wantRequeue: []int{1},
		},
		{
			name: "requeue failure", path: path,
			trigger: &fakeTrigger{run: failedRun}, control: fakeControl{}, tasks: &fakeRunTasks{requeueErr: errors.New("db down")},
			status: http.StatusInternalServerError, wantBody: `"code":"internal"`, wantRequeue: []int{1},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mux := http.NewServeMux()
			Routes(mux, Deps{Pipelines: &fakeLister{}, Runs: &fakeRunLister{}, Trigger: tt.trigger, Control: tt.control, Tasks: tt.tasks,
				MaxBodyBytes: 1 << 20, Log: slog.New(slog.DiscardHandler)})
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequestWithContext(asCluster(t), http.MethodPost, tt.path, nil))
			if rec.Code != tt.status || !strings.Contains(rec.Body.String(), tt.wantBody) {
				t.Fatalf("response = %d %s, want %d containing %s", rec.Code, rec.Body, tt.status, tt.wantBody)
			}
			if !reflect.DeepEqual(tt.tasks.requeues, tt.wantRequeue) || len(tt.tasks.calls) != tt.wantCancel {
				t.Fatalf("requeues = %v, cancels = %v; want %v and %d cancels", tt.tasks.requeues, tt.tasks.calls, tt.wantRequeue, tt.wantCancel)
			}
		})
	}
}

func TestCancelRun(t *testing.T) {
	const id = "11111111-1111-1111-1111-111111111111"
	cancelledRun := emailRun()
	cancelledRun.State = RunCancelled
	cancelledRun.FinishedAt = ptr(emailRun().StartedAt.Add(time.Minute))
	succeededRun := emailRun()
	succeededRun.State = RunSucceeded
	tests := []struct {
		name      string
		path      string
		control   fakeControl
		tasks     *fakeRunTasks
		status    int
		wantState string
		wantCalls int
	}{
		{"cancels a running run", "/v1/runs/" + id + "/cancel", fakeControl{run: cancelledRun, cancelled: true}, &fakeRunTasks{}, http.StatusOK, `"state":"cancelled"`, 1},
		{"finished run is returned unchanged", "/v1/runs/" + id + "/cancel", fakeControl{run: succeededRun}, &fakeRunTasks{}, http.StatusOK, `"state":"succeeded"`, 0},
		{"task cancellation failure still answers", "/v1/runs/" + id + "/cancel", fakeControl{run: cancelledRun, cancelled: true}, &fakeRunTasks{err: errors.New("db down")}, http.StatusOK, `"state":"cancelled"`, 1},
		{"unknown run", "/v1/runs/" + id + "/cancel", fakeControl{err: ErrRunNotFound}, &fakeRunTasks{}, http.StatusNotFound, `"code":"run_not_found"`, 0},
		{"non-UUID", "/v1/runs/abc/cancel", fakeControl{}, &fakeRunTasks{}, http.StatusNotFound, `"code":"run_not_found"`, 0},
		{"store error", "/v1/runs/" + id + "/cancel", fakeControl{err: errors.New("db down")}, &fakeRunTasks{}, http.StatusInternalServerError, `"code":"internal"`, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mux := http.NewServeMux()
			Routes(mux, Deps{Pipelines: &fakeLister{}, Runs: &fakeRunLister{}, Trigger: &fakeTrigger{}, Control: tt.control, Tasks: tt.tasks,
				MaxBodyBytes: 1 << 20, Log: slog.New(slog.DiscardHandler)})
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequestWithContext(asCluster(t), http.MethodPost, tt.path, nil))
			if rec.Code != tt.status || !strings.Contains(rec.Body.String(), tt.wantState) {
				t.Fatalf("response = %d %s, want %d containing %s", rec.Code, rec.Body, tt.status, tt.wantState)
			}
			if len(tt.tasks.calls) != tt.wantCalls {
				t.Fatalf("CancelRunTasks calls = %v, want %d", tt.tasks.calls, tt.wantCalls)
			}
		})
	}
}

func TestTriggerStartsATraceUnlessTheCallerSentOne(t *testing.T) {
	const caller = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	path := "/v1/pipelines/cello-dev/customer-email/runs"

	t.Run("without a header", func(t *testing.T) {
		trigger := &fakeTrigger{run: emailRun(), created: true}
		post(t, trigger, path, "", nil)
		if trigger.options.Traceparent == "" || trigger.options.TraceParentSpanID != "" {
			t.Errorf("options = %+v, want a new traceparent and no parent span", trigger.options)
		}
	})

	t.Run("with a valid traceparent", func(t *testing.T) {
		trigger := &fakeTrigger{run: emailRun(), created: true}
		post(t, trigger, path, "", http.Header{"Traceparent": {caller}, "Tracestate": {"vendor=x"}})
		o := trigger.options
		if !strings.HasPrefix(o.Traceparent, "00-4bf92f3577b34da6a3ce929d0e0e4736-") || strings.Contains(o.Traceparent, "00f067aa0ba902b7") ||
			o.TraceParentSpanID != "00f067aa0ba902b7" || o.Tracestate != "vendor=x" {
			t.Errorf("options = %+v, want a child of the caller's span in its trace", o)
		}
	})

	t.Run("with a malformed traceparent", func(t *testing.T) {
		trigger := &fakeTrigger{run: emailRun(), created: true}
		post(t, trigger, path, "", http.Header{"Traceparent": {"garbage"}})
		if trigger.options.Traceparent == "" || trigger.options.TraceParentSpanID != "" {
			t.Errorf("options = %+v, want a new trace", trigger.options)
		}
	})
}

type fakeEvents struct {
	events []StoredEvent
	more   bool
	err    error

	runID string
	after int64
	limit int
}

func (f *fakeEvents) ListEvents(_ context.Context, runID string, after int64, limit int) ([]StoredEvent, bool, error) {
	f.runID, f.after, f.limit = runID, after, limit
	return f.events, f.more, f.err
}

func TestRunEvents(t *testing.T) {
	const id = "11111111-1111-1111-1111-111111111111"
	at := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	events := []StoredEvent{
		{Seq: 3, Type: EventRunStarted, At: at, Detail: []byte(`{"trigger":"api"}`)},
		{Seq: 4, Type: EventStageQueued, At: at, Detail: []byte(`{"tasks":1}`)},
	}
	tests := []struct {
		name      string
		query     string
		path      string
		fake      *fakeEvents
		status    int
		want      string
		wantAfter int64
		wantLimit int
	}{
		{name: "default paging", query: "", fake: &fakeEvents{events: events}, status: http.StatusOK, wantLimit: 100,
			want: `{"events":[{"seq":3,"type":"run_started","at":"2026-12-05T12:00:00Z","detail":{"trigger":"api"}},{"seq":4,"type":"stage_queued","at":"2026-12-05T12:00:00Z","detail":{"tasks":1}}]}`},
		{name: "after and limit are passed through", query: "?after=2&limit=2", fake: &fakeEvents{events: events, more: true}, status: http.StatusOK, wantAfter: 2, wantLimit: 2,
			want: `],"nextAfter":4}`},
		{name: "empty history", query: "?after=9", fake: &fakeEvents{}, status: http.StatusOK, wantAfter: 9, wantLimit: 100, want: `{"events":[]}`},
		{name: "after is not a number", query: "?after=x", fake: &fakeEvents{}, status: http.StatusBadRequest, want: `after must be a non-negative integer`},
		{name: "after is negative", query: "?after=-1", fake: &fakeEvents{}, status: http.StatusBadRequest, want: `after must be a non-negative integer`},
		{name: "limit is zero", query: "?limit=0", fake: &fakeEvents{}, status: http.StatusBadRequest, want: `limit must be an integer between 1 and 500`},
		{name: "limit is too large", query: "?limit=501", fake: &fakeEvents{}, status: http.StatusBadRequest, want: `limit must be an integer between 1 and 500`},
		{name: "unknown run", query: "", fake: &fakeEvents{err: ErrRunNotFound}, status: http.StatusNotFound, wantLimit: 100, want: `"code":"run_not_found"`},
		{name: "not a UUID", query: "", path: "/v1/runs/abc/events", fake: &fakeEvents{}, status: http.StatusNotFound, want: `"code":"run_not_found"`},
		{name: "store error", query: "", fake: &fakeEvents{err: errors.New("db down")}, status: http.StatusInternalServerError, wantLimit: 100, want: `"code":"internal"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mux := http.NewServeMux()
			Routes(mux, Deps{Pipelines: &fakeLister{}, Runs: &fakeRunLister{}, Trigger: &fakeTrigger{}, Events: tt.fake, MaxBodyBytes: 1 << 20, Log: slog.New(slog.DiscardHandler)})
			path := tt.path
			if path == "" {
				path = "/v1/runs/" + id + "/events"
			}
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequestWithContext(asCluster(t), http.MethodGet, path+tt.query, nil))

			if rec.Code != tt.status || !strings.Contains(rec.Body.String(), tt.want) {
				t.Fatalf("response = %d %s, want %d containing %s", rec.Code, rec.Body, tt.status, tt.want)
			}
			if tt.wantLimit != 0 && (tt.fake.after != tt.wantAfter || tt.fake.limit != tt.wantLimit) {
				t.Errorf("ListEvents got after %d limit %d, want %d and %d", tt.fake.after, tt.fake.limit, tt.wantAfter, tt.wantLimit)
			}
		})
	}
	t.Run("nextAfter only when more events exist", func(t *testing.T) {
		mux := http.NewServeMux()
		Routes(mux, Deps{Pipelines: &fakeLister{}, Runs: &fakeRunLister{}, Trigger: &fakeTrigger{}, Events: &fakeEvents{events: events}, MaxBodyBytes: 1 << 20, Log: slog.New(slog.DiscardHandler)})
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequestWithContext(asCluster(t), http.MethodGet, "/v1/runs/"+id+"/events", nil))
		if strings.Contains(rec.Body.String(), "nextAfter") {
			t.Errorf("body %s has nextAfter without more events", rec.Body)
		}
	})
}

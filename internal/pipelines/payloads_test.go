package pipelines

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cellodotdev/cello/api/v1alpha1"
	"github.com/cellodotdev/cello/internal/platform/objectstore"
)

// memStore is an in-memory PayloadStore.
type memStore struct {
	mu      sync.Mutex
	objects map[string][]byte
	deleted []string
}

func newMemStore(objects map[string]string) *memStore {
	m := &memStore{objects: map[string][]byte{}}
	for key, body := range objects {
		m.objects[key] = []byte(body)
	}
	return m
}

func (m *memStore) Put(_ context.Context, key string, r io.Reader, _ int64) error {
	body, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects[key] = body
	return nil
}

func (m *memStore) Get(_ context.Context, key string) (io.ReadCloser, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	body, ok := m.objects[key]
	if !ok {
		return nil, 0, objectstore.ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(body)), int64(len(body)), nil
}

func (m *memStore) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, key)
	m.deleted = append(m.deleted, key)
	return nil
}

func (m *memStore) keys() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var keys []string
	for key := range m.objects {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

func (m *memStore) get(key string) (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	body, ok := m.objects[key]
	return string(body), ok
}

func TestTriggerWithPayloadStore(t *testing.T) {
	const maxBody, maxPayload = 1 << 20, 4 << 20
	trigger := func(store PayloadStore, f *fakeTrigger, input string) *httptest.ResponseRecorder {
		t.Helper()
		mux := http.NewServeMux()
		Routes(mux, Deps{Pipelines: &fakeLister{}, Runs: &fakeRunLister{}, Trigger: f, MaxBodyBytes: maxBody,
			Payloads: store, MaxPayloadBytes: maxPayload, Log: slog.New(slog.DiscardHandler)})
		body := `{"input":"` + input + `"}`
		req := httptest.NewRequestWithContext(asCluster(t), http.MethodPost, emailRunPath, strings.NewReader(body))
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	t.Run("a 2 MiB input is stored and the run gets its key", func(t *testing.T) {
		store := newMemStore(nil)
		f := &fakeTrigger{run: emailRun(), created: true}
		rec := trigger(store, f, strings.Repeat("a", 2<<20))
		if rec.Code != http.StatusCreated {
			t.Fatalf("status = %d, body %s", rec.Code, rec.Body)
		}
		keys := store.keys()
		if len(keys) != 1 || !strings.HasPrefix(keys[0], "inputs/") || len(keys[0]) != len("inputs/")+32 {
			t.Fatalf("stored keys = %v, want one inputs/<32 hex>", keys)
		}
		if f.inputRef != keys[0] || f.input != "null" {
			t.Fatalf("TriggerRun got input %q and ref %q, want null and %q", f.input, f.inputRef, keys[0])
		}
		if body, _ := store.get(keys[0]); len(body) != 2<<20+2 {
			t.Fatalf("stored %d bytes, want the 2 MiB input with its quotes", len(body))
		}
	})

	t.Run("a 512 KiB input stays inline", func(t *testing.T) {
		store := newMemStore(nil)
		f := &fakeTrigger{run: emailRun(), created: true}
		if rec := trigger(store, f, strings.Repeat("a", 512<<10)); rec.Code != http.StatusCreated {
			t.Fatalf("status = %d", rec.Code)
		}
		if len(store.keys()) != 0 || f.inputRef != "" || len(f.input) != 512<<10+2 {
			t.Fatalf("stored %v, ref %q, input of %d bytes; want it inline", store.keys(), f.inputRef, len(f.input))
		}
	})

	t.Run("above the payload limit", func(t *testing.T) {
		store := newMemStore(nil)
		f := &fakeTrigger{run: emailRun(), created: true}
		rec := trigger(store, f, strings.Repeat("a", maxPayload+1))
		if rec.Code != http.StatusRequestEntityTooLarge || f.called || len(store.keys()) != 0 {
			t.Fatalf("status = %d, TriggerRun called %v, stored %v; want 413 and nothing stored", rec.Code, f.called, store.keys())
		}
	})

	t.Run("without a store the body limit stays", func(t *testing.T) {
		f := &fakeTrigger{run: emailRun(), created: true}
		rec := trigger(nil, f, strings.Repeat("a", 2<<20))
		if rec.Code != http.StatusRequestEntityTooLarge || f.called {
			t.Fatalf("status = %d, TriggerRun called %v; want 413 as before", rec.Code, f.called)
		}
	})

	t.Run("the object of an existing run is deleted again", func(t *testing.T) {
		store := newMemStore(nil)
		f := &fakeTrigger{run: emailRun(), created: false}
		if rec := trigger(store, f, strings.Repeat("a", 2<<20)); rec.Code != http.StatusOK {
			t.Fatalf("status = %d", rec.Code)
		}
		if len(store.keys()) != 0 || len(store.deleted) != 1 {
			t.Fatalf("objects %v, deleted %v; want the unused input removed", store.keys(), store.deleted)
		}
	})

	t.Run("the object of a refused trigger is deleted again", func(t *testing.T) {
		store := newMemStore(nil)
		f := &fakeTrigger{err: ErrPipelineSuspended}
		if rec := trigger(store, f, strings.Repeat("a", 2<<20)); rec.Code != http.StatusConflict {
			t.Fatalf("status = %d", rec.Code)
		}
		if len(store.keys()) != 0 {
			t.Fatalf("objects %v, want none", store.keys())
		}
	})
}

func payloadStages() []v1alpha1.Stage {
	return []v1alpha1.Stage{
		{Name: "load", Image: "x"},
		{Name: "score", Image: "x", FanOut: v1alpha1.FanOutPerItem, BatchSize: ptr(int32(2))},
		{Name: "report", Image: "x"},
	}
}

func TestEnginePassesReferencesThrough(t *testing.T) {
	stages := []v1alpha1.Stage{{Name: "load", Image: "x"}, {Name: "plain", Image: "x"}}
	runs := &fakeRuns{running: []Run{{ID: "r1", Stages: stages, Input: []byte("null"), InputRef: "inputs/abc"}}}
	queue := &fakeQueue{tasks: map[string][]testTask{}}
	store := newMemStore(nil)
	e := NewEngine(EngineConfig{Runs: runs, Queue: queue, Payloads: store, InlineLimit: 100, Interval: time.Second, Now: time.Now, Log: slog.New(slog.DiscardHandler)})

	e.Tick(t.Context()) // stage 0 receives the run's input reference without reading it
	if want := []enqueueCall{{"r1", 0, "load", []string{"ref:inputs/abc"}}}; !equalCalls(queue.enqueued, want) {
		t.Fatalf("enqueued = %+v, want %+v", queue.enqueued, want)
	}

	// A plain stage after a plain stage passes the previous output reference on unchanged.
	queue.tasks["r1/0"] = []testTask{{Succeeded: true, OutputRef: "tasks/t1/output"}}
	queue.enqueued = nil
	e.Tick(t.Context())
	if want := []enqueueCall{{"r1", 1, "plain", []string{"ref:tasks/t1/output"}}}; !equalCalls(queue.enqueued, want) {
		t.Fatalf("enqueued = %+v, want %+v", queue.enqueued, want)
	}
	if len(store.keys()) != 0 {
		t.Fatalf("the engine touched object storage: %v", store.keys())
	}
}

func TestEngineResolvesReferencesForFanOutAndFanIn(t *testing.T) {
	store := newMemStore(map[string]string{
		"tasks/a/output": `[1,2,3]`,
		"tasks/b/output": `["x","y"]`,
	})
	runs := &fakeRuns{running: []Run{{ID: "r1", Stages: payloadStages(), StageIndex: 1}}}
	queue := &fakeQueue{tasks: map[string][]testTask{
		"r1/0": {{Succeeded: true, OutputRef: "tasks/a/output"}},
	}}
	e := NewEngine(EngineConfig{Runs: runs, Queue: queue, Payloads: store, InlineLimit: 1 << 20, Interval: time.Second, Now: time.Now, Log: slog.New(slog.DiscardHandler)})
	e.Tick(t.Context())

	want := []enqueueCall{{"r1", 1, "score", []string{"[1,2]", "[3]"}}}
	if !equalCalls(queue.enqueued, want) {
		t.Fatalf("fan-out enqueued = %+v, want %+v", queue.enqueued, want)
	}

	// Fan-in: previous outputs, inline and by reference, are combined.
	queue.enqueued = nil
	queue.tasks["r1/1"] = []testTask{{Succeeded: true, Output: []byte(`"p"`)}, {Succeeded: true, OutputRef: "tasks/b/output"}}
	runs.running = []Run{{ID: "r1", Stages: payloadStages(), StageIndex: 2}}
	e.Tick(t.Context())
	want = []enqueueCall{{"r1", 2, "report", []string{`["p",["x","y"]]`}}}
	if !equalCalls(queue.enqueued, want) {
		t.Fatalf("fan-in enqueued = %+v, want %+v", queue.enqueued, want)
	}
}

func TestEngineStoresLargeBuiltInputs(t *testing.T) {
	store := newMemStore(map[string]string{"tasks/a/output": `["aaaaaaaaaaaaaaaaaaaa","b","cccccccccccccccccccc"]`})
	runs := &fakeRuns{running: []Run{{ID: "r1", Stages: payloadStages(), StageIndex: 1}}}
	queue := &fakeQueue{tasks: map[string][]testTask{"r1/0": {{Succeeded: true, OutputRef: "tasks/a/output"}}}}
	// The first batch is 28 bytes and exceeds the limit of 25, the second one is 24 bytes.
	e := NewEngine(EngineConfig{Runs: runs, Queue: queue, Payloads: store, InlineLimit: 25, Interval: time.Second, Now: time.Now, Log: slog.New(slog.DiscardHandler)})
	e.Tick(t.Context())

	want := []enqueueCall{{"r1", 1, "score", []string{"ref:runs/r1/1/0", `["cccccccccccccccccccc"]`}}}
	if !equalCalls(queue.enqueued, want) {
		t.Fatalf("enqueued = %+v, want %+v", queue.enqueued, want)
	}
	if got, ok := store.get("runs/r1/1/0"); !ok || got != `["aaaaaaaaaaaaaaaaaaaa","b"]` {
		t.Fatalf("stored input = %q (found %v)", got, ok)
	}

	t.Run("without a store everything stays inline", func(t *testing.T) {
		queue := &fakeQueue{tasks: map[string][]testTask{"r1/0": {succeeded(`["aaaaaaaaaaaaaaaaaaaa","b","cccccccccccccccccccc"]`)}}}
		NewEngine(EngineConfig{Runs: runs, Queue: queue, InlineLimit: 25, Interval: time.Second, Now: time.Now, Log: slog.New(slog.DiscardHandler)}).Tick(t.Context())
		want := []enqueueCall{{"r1", 1, "score", []string{`["aaaaaaaaaaaaaaaaaaaa","b"]`, `["cccccccccccccccccccc"]`}}}
		if !equalCalls(queue.enqueued, want) {
			t.Fatalf("enqueued = %+v, want %+v", queue.enqueued, want)
		}
	})
}

func TestEngineMissingPayloadFailsTheRun(t *testing.T) {
	runs := &fakeRuns{running: []Run{{ID: "r1", Stages: payloadStages(), StageIndex: 1}}}
	queue := &fakeQueue{tasks: map[string][]testTask{"r1/0": {{Succeeded: true, OutputRef: "tasks/gone/output"}}}}
	NewEngine(EngineConfig{Runs: runs, Queue: queue, Payloads: newMemStore(nil), InlineLimit: 1 << 20, Interval: time.Second, Now: time.Now, Log: slog.New(slog.DiscardHandler)}).Tick(t.Context())

	want := []finishCall{{"r1", RunFailed, "stage score: a payload of stage load is missing from object storage"}}
	if len(runs.finished) != 1 || runs.finished[0] != want[0] || len(queue.enqueued) != 0 {
		t.Fatalf("finished = %+v, enqueued = %+v; want the run failed", runs.finished, queue.enqueued)
	}
}

func TestEngineReferenceWithoutStoreIsRetried(t *testing.T) {
	runs := &fakeRuns{running: []Run{{ID: "r1", Stages: payloadStages(), StageIndex: 1}}}
	queue := &fakeQueue{tasks: map[string][]testTask{"r1/0": {{Succeeded: true, OutputRef: "tasks/a/output"}}}}
	newTestEngine(runs, queue, time.Now()).Tick(t.Context())

	if len(runs.finished) != 0 || len(queue.enqueued) != 0 {
		t.Fatalf("finished = %+v, enqueued = %+v; want neither: the error is logged and retried", runs.finished, queue.enqueued)
	}
}

func equalCalls(got, want []enqueueCall) bool {
	return slices.EqualFunc(got, want, func(a, b enqueueCall) bool {
		return a.runID == b.runID && a.stageIndex == b.stageIndex && a.taskName == b.taskName && slices.Equal(a.inputs, b.inputs)
	})
}

// fakeRunPayloads reports fixed object keys for runs.
type fakeRunPayloads struct{ refs []string }

func (f fakeRunPayloads) RunPayloadRefs(context.Context, []string) ([]string, error) {
	return f.refs, nil
}

func TestPrunerDeletesPayloadsOfPrunedRuns(t *testing.T) {
	store := newMemStore(map[string]string{"inputs/abc": "1", "tasks/t1/output": "2", "runs/r1/1/0": "3", "keep": "4"})
	runs := &fakePrunableRuns{pending: []PrunableRun{{ID: "a", InputRef: "inputs/abc"}, {ID: "b"}}}
	p := NewPruner(runs, fakeRunPayloads{refs: []string{"tasks/t1/output", "runs/r1/1/0", "runs/r1/1/0"}}, store, time.Hour, time.Hour, 10, time.Now, slog.New(slog.DiscardHandler))
	p.prune(t.Context())

	if got := store.keys(); !slices.Equal(got, []string{"keep"}) {
		t.Fatalf("objects left = %v, want only the unrelated one", got)
	}
	if len(store.deleted) != 3 {
		t.Fatalf("deleted %v, want each distinct key once", store.deleted)
	}
}

func TestPrunerKeepsPayloadsWhenARunSurvives(t *testing.T) {
	store := newMemStore(map[string]string{"inputs/abc": "1"})
	runs := &fakePrunableRuns{pending: []PrunableRun{{ID: "a", InputRef: "inputs/abc"}, {ID: "b"}}, deleteOnly: 1}
	p := NewPruner(runs, fakeRunPayloads{}, store, time.Hour, time.Hour, 10, time.Now, slog.New(slog.DiscardHandler))
	p.prune(t.Context())

	if len(store.deleted) != 0 {
		t.Fatalf("deleted %v, want nothing when a run of the batch was not deleted", store.deleted)
	}
}

// fakePrunableRuns serves PrunableRun values once and deletes up to deleteOnly of them (all when zero).
type fakePrunableRuns struct {
	pending    []PrunableRun
	deleteOnly int
}

func (f *fakePrunableRuns) PrunableRuns(_ context.Context, _ *time.Time, limit int) ([]PrunableRun, error) {
	runs := f.pending[:min(limit, len(f.pending))]
	f.pending = f.pending[len(runs):]
	return runs, nil
}

func (f *fakePrunableRuns) DeleteRuns(_ context.Context, ids []string) (int, error) {
	if f.deleteOnly > 0 {
		return min(f.deleteOnly, len(ids)), nil
	}
	return len(ids), nil
}

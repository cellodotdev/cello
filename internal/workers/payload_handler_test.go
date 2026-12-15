package workers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/cellodotdev/cello/internal/platform/authn"
	"github.com/cellodotdev/cello/internal/platform/objectstore"
)

// memStore is an in-memory PayloadStore.
type memStore struct {
	mu      sync.Mutex
	objects map[string][]byte
}

func newMemStore(objects map[string]string) *memStore {
	m := &memStore{objects: map[string][]byte{}}
	for key, body := range objects {
		m.objects[key] = []byte(body)
	}
	return m
}

func (m *memStore) Put(_ context.Context, key string, r io.Reader, size int64) error {
	body, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if int64(len(body)) != size {
		return errors.New("size mismatch")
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

func (m *memStore) get(key string) (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	body, ok := m.objects[key]
	return string(body), ok
}

func newPayloadMux(f *fake, store PayloadStore, maxPayload int64) *http.ServeMux {
	mux := http.NewServeMux()
	Routes(mux, Deps{
		Registry: f, Queue: f, Waker: NewWaker(), Timing: testTiming(), MaxBodyBytes: 1 << 20,
		Payloads: store, MaxPayloadBytes: maxPayload, BareTasks: true, Log: slog.New(slog.DiscardHandler),
	})
	return mux
}

// putOutput sends the task's output with the given body and Content-Length (-1: unknown).
func putOutput(t *testing.T, mux http.Handler, body io.Reader, contentLength int64) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(authn.WithPrincipal(t.Context(), testPrincipal), http.MethodPut, outputPath, body)
	req.ContentLength = contentLength
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

const (
	inputPath  = "/v1/workers/" + workerID + "/tasks/" + taskID + "/input"
	outputPath = "/v1/workers/" + workerID + "/tasks/" + taskID + "/output"
	resultPath = "/v1/workers/" + workerID + "/tasks/" + taskID + "/result"
	outputRef  = "tasks/" + taskID + "/output"
)

func TestTaskInput(t *testing.T) {
	t.Run("inline input", func(t *testing.T) {
		f := &fake{task: Task{ID: taskID, Input: json.RawMessage(`{"a":1}`)}}
		rec := do(t, newPayloadMux(f, nil, 0), http.MethodGet, inputPath, "")
		if rec.Code != http.StatusOK || rec.Body.String() != `{"a":1}` || rec.Header().Get("Content-Type") != "application/json" {
			t.Fatalf("response = %d %q (%s)", rec.Code, rec.Body, rec.Header().Get("Content-Type"))
		}
	})

	t.Run("referenced input is streamed from object storage", func(t *testing.T) {
		store := newMemStore(map[string]string{"inputs/abc": `{"big":true}`})
		f := &fake{task: Task{ID: taskID, Input: json.RawMessage(`null`), InputRef: "inputs/abc"}}
		rec := do(t, newPayloadMux(f, store, 1<<24), http.MethodGet, inputPath, "")
		if rec.Code != http.StatusOK || rec.Body.String() != `{"big":true}` || rec.Header().Get("Content-Length") != "12" ||
			rec.Header().Get("Content-Type") != "application/json" {
			t.Fatalf("response = %d %q (length %s, type %s)", rec.Code, rec.Body, rec.Header().Get("Content-Length"), rec.Header().Get("Content-Type"))
		}
	})

	t.Run("missing object fails the task without a retry", func(t *testing.T) {
		f := &fake{task: Task{ID: taskID, Input: json.RawMessage(`null`), InputRef: "inputs/gone"}}
		rec := do(t, newPayloadMux(f, newMemStore(nil), 1<<24), http.MethodGet, inputPath, "")
		assertBody(t, rec, http.StatusNotFound, errBody("payload_not_found", "input payload not found"))
		if len(f.completed) != 1 || f.completed[0].State != StateFailed || !f.completed[0].NonRetryable || f.completed[0].ErrorMessage != "input payload not found" {
			t.Fatalf("completed = %+v, want one non-retryable failure", f.completed)
		}
	})

	t.Run("task not assigned to the worker", func(t *testing.T) {
		rec := do(t, newPayloadMux(&fake{err: ErrTaskNotAssigned}, nil, 0), http.MethodGet, inputPath, "")
		assertBody(t, rec, http.StatusConflict, errBody("task_not_assigned", "task is not assigned to this worker"))
	})

	t.Run("non-uuid ids", func(t *testing.T) {
		rec := do(t, newPayloadMux(&fake{}, nil, 0), http.MethodGet, "/v1/workers/nope/tasks/"+taskID+"/input", "")
		assertBody(t, rec, http.StatusConflict, errBody("task_not_assigned", "task is not assigned to this worker"))
	})
}

func TestTaskOutput(t *testing.T) {
	assigned := &fake{task: Task{ID: taskID}}

	t.Run("stores the body under the task's output key", func(t *testing.T) {
		store := newMemStore(nil)
		body := `{"result":[1,2,3]}`
		rec := putOutput(t, newPayloadMux(assigned, store, 1<<20), strings.NewReader(body), int64(len(body)))
		assertBody(t, rec, http.StatusCreated, `{"outputRef":"`+outputRef+`"}`)
		if got, ok := store.get(outputRef); !ok || got != body {
			t.Fatalf("stored %q (found %v), want %q", got, ok, body)
		}
	})

	t.Run("task not assigned", func(t *testing.T) {
		rec := putOutput(t, newPayloadMux(&fake{err: ErrTaskNotAssigned}, newMemStore(nil), 1<<20), strings.NewReader("1"), 1)
		assertBody(t, rec, http.StatusConflict, errBody("task_not_assigned", "task is not assigned to this worker"))
	})

	t.Run("Content-Length is required", func(t *testing.T) {
		rec := putOutput(t, newPayloadMux(assigned, newMemStore(nil), 1<<20), strings.NewReader("1"), -1)
		assertBody(t, rec, http.StatusBadRequest, errBody("invalid_request", "Content-Length is required"))
	})

	t.Run("above the payload limit", func(t *testing.T) {
		store := newMemStore(nil)
		rec := putOutput(t, newPayloadMux(assigned, store, 8), strings.NewReader("123456789"), 9)
		assertBody(t, rec, http.StatusRequestEntityTooLarge, errBody("payload_too_large", "payload too large"))
		if _, ok := store.get(outputRef); ok {
			t.Fatal("an oversized output was stored")
		}
	})

	t.Run("without object storage", func(t *testing.T) {
		rec := putOutput(t, newPayloadMux(assigned, nil, 0), strings.NewReader("1"), 1)
		assertBody(t, rec, http.StatusRequestEntityTooLarge, errBody("payload_too_large", "payload too large"))
	})
}

func TestResultWithOutputRef(t *testing.T) {
	mux := func(f *fake) http.Handler { return newPayloadMux(f, newMemStore(nil), 1<<20) }

	t.Run("accepts the task's own output key", func(t *testing.T) {
		f := &fake{}
		rec := do(t, mux(f), http.MethodPost, resultPath, `{"status":"succeeded","outputRef":"`+outputRef+`"}`)
		assertBody(t, rec, http.StatusNoContent, "")
		if got := f.completed[0]; got.State != StateSucceeded || got.OutputRef != outputRef || string(got.Output) != "null" {
			t.Fatalf("result = %+v", got)
		}
	})

	t.Run("rejects another task's key", func(t *testing.T) {
		f := &fake{}
		rec := do(t, mux(f), http.MethodPost, resultPath, `{"status":"succeeded","outputRef":"tasks/0198a3c4-0000-7000-8000-000000000099/output"}`)
		assertBody(t, rec, http.StatusBadRequest, errBody("invalid_request", "outputRef does not belong to this task"))
		if len(f.completed) != 0 {
			t.Fatal("store was called")
		}
	})

	t.Run("rejects output together with outputRef", func(t *testing.T) {
		f := &fake{}
		rec := do(t, mux(f), http.MethodPost, resultPath, `{"status":"succeeded","output":1,"outputRef":"`+outputRef+`"}`)
		assertBody(t, rec, http.StatusBadRequest, errBody("invalid_request", "output and outputRef are mutually exclusive"))
	})
}

func TestRegisterReportsPayloadLimits(t *testing.T) {
	body := `{"name":"pod","tasks":["a"]}`
	t.Run("with object storage", func(t *testing.T) {
		rec := do(t, newPayloadMux(&fake{}, newMemStore(nil), 16<<20), http.MethodPost, "/v1/workers", body)
		if !strings.Contains(rec.Body.String(), `"maxInlineBytes":1048576,"maxPayloadBytes":16777216`) {
			t.Fatalf("body = %s", rec.Body)
		}
	})
	t.Run("without object storage", func(t *testing.T) {
		rec := do(t, newPayloadMux(&fake{}, nil, 16<<20), http.MethodPost, "/v1/workers", body)
		if !strings.Contains(rec.Body.String(), `"maxInlineBytes":1048576,"maxPayloadBytes":0`) {
			t.Fatalf("body = %s", rec.Body)
		}
	})
}

func TestTaskJSONCarriesRefs(t *testing.T) {
	task := Task{ID: taskID, Name: "a", State: StateAssigned, Attempt: 1, MaxAttempts: 1, Input: json.RawMessage(`null`), InputRef: "inputs/abc"}
	t.Run("poll task", func(t *testing.T) {
		f := &fake{claim: func(int) ([]Task, error) { return []Task{task}, nil }}
		rec := do(t, newPayloadMux(f, newMemStore(nil), 1<<20), http.MethodPost, "/v1/workers/"+workerID+"/poll", "")
		want := `{"tasks":[{"id":"` + taskID + `","name":"a","input":null,"inputRef":"inputs/abc","attempt":1,"maxAttempts":1,"priority":0}]}`
		assertBody(t, rec, http.StatusOK, want)
	})
	t.Run("task object", func(t *testing.T) {
		done := Task{ID: taskID, Name: "a", State: StateSucceeded, Attempt: 1, MaxAttempts: 1, Input: json.RawMessage(`null`), Output: json.RawMessage(`null`), OutputRef: outputRef}
		rec := do(t, newPayloadMux(&fake{task: done}, nil, 0), http.MethodGet, "/v1/tasks/"+taskID, "")
		if !strings.Contains(rec.Body.String(), `"outputRef":"`+outputRef+`"`) || !strings.Contains(rec.Body.String(), `"output":null`) {
			t.Fatalf("body = %s", rec.Body)
		}
	})
}

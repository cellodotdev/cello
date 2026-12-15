package workers

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"

	"github.com/cellodotdev/cello/internal/platform/httpx"
	"github.com/cellodotdev/cello/internal/platform/objectstore"
)

// PayloadStore holds payloads passed by reference. *objectstore.Client implements it.
type PayloadStore interface {
	Put(ctx context.Context, key string, r io.Reader, size int64) error
	Get(ctx context.Context, key string) (io.ReadCloser, int64, error)
}

// maxPayloadBytes is the largest payload by reference the orchestrator accepts; 0 without object storage.
func (d Deps) maxPayloadBytes() int64 {
	if d.Payloads == nil {
		return 0
	}
	return d.MaxPayloadBytes
}

// outputKey is the object key of the output a worker uploads for the task.
func outputKey(taskID string) string {
	return "tasks/" + taskID + "/output"
}

// taskInputHandler serves the input of a task assigned to the worker, from the database or from object storage.
func taskInputHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		workerID, taskID := r.PathValue("workerId"), r.PathValue("taskId")
		if !httpx.IsUUID(workerID) || !httpx.IsUUID(taskID) {
			writeStoreError(w, r, d.Log, ErrTaskNotAssigned)
			return
		}
		r = forTask(r, workerID, taskID)
		ctx := r.Context()
		t, err := d.Queue.AssignedTask(ctx, workerID, taskID)
		if err != nil {
			writeStoreError(w, r, d.Log, err)
			return
		}
		if t.InputRef == "" {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Length", strconv.Itoa(len(t.Input)))
			_, _ = w.Write(t.Input)
			return
		}
		if d.Payloads == nil {
			d.Log.ErrorContext(ctx, "task input is by reference but object storage is not configured")
			writeError(w, http.StatusInternalServerError, "internal", "internal error")
			return
		}
		body, size, err := d.Payloads.Get(ctx, t.InputRef)
		if errors.Is(err, objectstore.ErrNotFound) {
			// No retry can bring the object back: end the task now so that the worker does not run it.
			lost := Result{State: StateFailed, ErrorMessage: "input payload not found", NonRetryable: true}
			if err := d.Queue.Complete(ctx, workerID, taskID, lost); err != nil && !errors.Is(err, ErrTaskNotAssigned) {
				d.Log.ErrorContext(ctx, "fail task with a missing input payload failed", "error", err)
			}
			writeError(w, http.StatusNotFound, "payload_not_found", "input payload not found")
			return
		}
		if err != nil {
			d.Log.ErrorContext(ctx, "read input payload failed", "error", err)
			writeError(w, http.StatusInternalServerError, "internal", "internal error")
			return
		}
		defer body.Close()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
		if _, err := io.Copy(w, body); err != nil {
			d.Log.WarnContext(ctx, "stream input payload failed", "error", err)
		}
	}
}

type outputRefResponse struct {
	OutputRef string `json:"outputRef"`
}

// taskOutputHandler stores the raw JSON body as the output of a task assigned to the worker.
func taskOutputHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		workerID, taskID := r.PathValue("workerId"), r.PathValue("taskId")
		if !httpx.IsUUID(workerID) || !httpx.IsUUID(taskID) {
			writeStoreError(w, r, d.Log, ErrTaskNotAssigned)
			return
		}
		r = forTask(r, workerID, taskID)
		ctx := r.Context()
		if _, err := d.Queue.AssignedTask(ctx, workerID, taskID); err != nil {
			writeStoreError(w, r, d.Log, err)
			return
		}
		if r.ContentLength <= 0 {
			invalid(w, "Content-Length is required")
			return
		}
		if d.Payloads == nil || r.ContentLength > d.MaxPayloadBytes {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "payload too large")
			return
		}
		key := outputKey(taskID)
		if err := d.Payloads.Put(ctx, key, http.MaxBytesReader(w, r.Body, r.ContentLength), r.ContentLength); err != nil {
			if ctx.Err() != nil {
				return
			}
			d.Log.ErrorContext(ctx, "store output payload failed", "error", err)
			writeError(w, http.StatusInternalServerError, "internal", "internal error")
			return
		}
		httpx.WriteJSON(w, http.StatusCreated, outputRefResponse{OutputRef: key})
	}
}

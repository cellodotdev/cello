package pipelines

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/cellodotdev/cello/internal/platform/httpx"
)

// EventLister returns the history of a run. *Store implements it.
type EventLister interface {
	ListEvents(ctx context.Context, runID string, after int64, limit int) (events []StoredEvent, more bool, err error)
}

const (
	defaultEventLimit = 100
	maxEventLimit     = 500
)

type runEvent struct {
	Seq    int64           `json:"seq"`
	Type   string          `json:"type"`
	At     time.Time       `json:"at"`
	Detail json.RawMessage `json:"detail"`
}

type eventsResponse struct {
	Events    []runEvent `json:"events"`
	NextAfter *int64     `json:"nextAfter,omitempty"` // only when more events exist
}

func eventsHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		run, ok := d.permittedRun(w, r)
		if !ok {
			return
		}
		after := int64(0)
		if raw := r.URL.Query().Get("after"); raw != "" {
			n, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || n < 0 {
				writeError(w, http.StatusBadRequest, "invalid_request", "after must be a non-negative integer")
				return
			}
			after = n
		}
		limit := defaultEventLimit
		if raw := r.URL.Query().Get("limit"); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 1 || n > maxEventLimit {
				writeError(w, http.StatusBadRequest, "invalid_request", "limit must be an integer between 1 and 500")
				return
			}
			limit = n
		}

		events, more, err := d.Events.ListEvents(ctx, run.ID, after, limit)
		if errors.Is(err, ErrRunNotFound) {
			writeError(w, http.StatusNotFound, "run_not_found", "run not found")
			return
		}
		if err != nil {
			d.serverError(ctx, w, "list run events failed", err)
			return
		}
		out := eventsResponse{Events: make([]runEvent, 0, len(events))}
		for _, e := range events {
			out.Events = append(out.Events, runEvent(e))
		}
		if more && len(events) > 0 {
			last := events[len(events)-1].Seq
			out.NextAfter = &last
		}
		httpx.WriteJSON(w, http.StatusOK, out)
	}
}

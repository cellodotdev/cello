package audit

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/cellodotdev/cello/internal/platform/auditx"
	"github.com/cellodotdev/cello/internal/platform/authn"
	"github.com/cellodotdev/cello/internal/platform/database"
	"github.com/cellodotdev/cello/internal/platform/httpx"
)

// Lister returns audit records, newest first. *Store implements it.
type Lister interface {
	List(ctx context.Context, f Filter) (records []auditx.Record, more bool, err error)
}

const (
	defaultLimit = 50
	maxLimit     = 200
)

type recordView struct {
	ID            int64     `json:"id"`
	At            time.Time `json:"at"`
	Principal     string    `json:"principal"`
	Method        string    `json:"method"`
	Route         string    `json:"route"`
	Status        int       `json:"status"`
	Namespace     string    `json:"namespace,omitempty"`
	Pipeline      string    `json:"pipeline,omitempty"`
	RunID         string    `json:"runId,omitempty"`
	WorkerID      string    `json:"workerId,omitempty"`
	SourceAddress string    `json:"sourceAddress"`
}

type listResponse struct {
	Records    []recordView `json:"records"`
	NextCursor string       `json:"nextCursor,omitempty"` // only when older matching records exist
}

type cursor struct {
	ID int64 `json:"id"`
}

func writeError(w http.ResponseWriter, status int, code, text string) {
	httpx.WriteJSON(w, status, map[string]string{"code": code, "error": text})
}

// listHandler serves GET /v1/audit. A cluster-wide caller sees every record, including those without a
// namespace; any other caller sees the records of its own namespace only, and a namespace outside its grant
// gives an empty list, as for the other lists.
func listHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		limit := defaultLimit
		if raw := q.Get("limit"); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 1 || n > maxLimit {
				writeError(w, http.StatusBadRequest, "invalid_request", "limit must be an integer between 1 and 200")
				return
			}
			limit = n
		}
		filter := Filter{Limit: limit}
		if raw := q.Get("cursor"); raw != "" {
			c, ok := decodeCursor(raw)
			if !ok {
				writeError(w, http.StatusBadRequest, "invalid_request", "cursor is not valid")
				return
			}
			filter.Before = c.ID
		}

		p, _ := authn.PrincipalFrom(r.Context())
		requested := q.Get("namespace")
		if p.ClusterWide && requested == "" {
			filter.AllNamespaces = true
		} else {
			namespace, ok := p.ListNamespace(requested)
			if !ok {
				httpx.WriteJSON(w, http.StatusOK, listResponse{Records: []recordView{}})
				return
			}
			filter.Namespace = namespace
		}

		records, more, err := d.Records.List(r.Context(), filter)
		if err != nil {
			d.serverError(r.Context(), w, "list audit records failed", err)
			return
		}
		out := listResponse{Records: make([]recordView, 0, len(records))}
		for _, rec := range records {
			out.Records = append(out.Records, recordView{
				ID: rec.ID, At: rec.At, Principal: rec.Principal, Method: rec.Method, Route: rec.Route, Status: rec.Status,
				Namespace: rec.Namespace, Pipeline: rec.Pipeline, RunID: rec.RunID, WorkerID: rec.WorkerID, SourceAddress: rec.SourceAddress,
			})
		}
		if more && len(records) > 0 {
			raw, _ := json.Marshal(cursor{ID: records[len(records)-1].ID})
			out.NextCursor = base64.RawURLEncoding.EncodeToString(raw)
		}
		httpx.WriteJSON(w, http.StatusOK, out)
	}
}

func decodeCursor(raw string) (cursor, bool) {
	b, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return cursor{}, false
	}
	var c cursor
	if err := json.Unmarshal(b, &c); err != nil || c.ID < 1 {
		return cursor{}, false
	}
	return c, true
}

// serverError answers a failed store call: 503 unavailable with Retry-After while Postgres cannot be reached, which the
// readiness check, the engine and the reaper already report and which would flood the log request by request, and a logged
// 500 otherwise.
func (d Deps) serverError(ctx context.Context, w http.ResponseWriter, msg string, err error, attrs ...any) {
	unavailable := database.Unavailable(err)
	if !unavailable {
		d.Log.ErrorContext(ctx, msg, append(attrs, "error", err)...)
	}
	httpx.WriteServerError(w, unavailable)
}

// Package auditx records who called which mutating API route (ADR-0017). A Recorder wraps handlers; it writes
// one Record per call, after the response, through a Sink.
package auditx

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/cellodotdev/cello/internal/platform/authn"
	"github.com/cellodotdev/cello/internal/platform/httpx"
)

// Record is one audited API call.
type Record struct {
	ID            int64 // set by the store
	At            time.Time
	Principal     string // the caller's Kubernetes username
	Method        string
	Route         string // the route pattern's path, e.g. /v1/pipelines/{namespace}/{name}/runs
	Status        int
	Namespace     string // of the pipeline or run the call addressed; empty when none
	Pipeline      string
	RunID         string
	WorkerID      string
	SourceAddress string // host of the connection's remote address
}

// Sink stores records.
type Sink interface {
	Append(ctx context.Context, r Record) error
}

// appendTimeout bounds the write of one record.
const appendTimeout = 5 * time.Second

// Recorder audits the handlers it wraps. Auditing is best effort after the call: the response is already
// written when the record is appended, so a failing Sink is logged and never fails the request.
type Recorder struct {
	Sink Sink
	Log  *slog.Logger
}

type recordKey struct{}

// Wrap returns next that appends a Record for every call by an authenticated principal, rejections
// included. Requests without a principal are not recorded: Middleware answers them with 401 before any
// route runs. A nil Recorder or Sink returns next unchanged.
func (rec *Recorder) Wrap(next http.HandlerFunc) http.HandlerFunc {
	if rec == nil || rec.Sink == nil {
		return next
	}
	return func(w http.ResponseWriter, r *http.Request) {
		record := &Record{
			At:            time.Now(),
			Method:        r.Method,
			Route:         routeOf(r.Pattern),
			Namespace:     r.PathValue("namespace"),
			Pipeline:      r.PathValue("name"),
			SourceAddress: hostOf(r.RemoteAddr),
		}
		if id := r.PathValue("runId"); httpx.IsUUID(id) {
			record.RunID = id
		}
		if id := r.PathValue("workerId"); httpx.IsUUID(id) {
			record.WorkerID = id
		}
		out := httpx.NewStatusRecorder(w)
		next(out, r.WithContext(context.WithValue(r.Context(), recordKey{}, record)))

		p, ok := authn.PrincipalFrom(r.Context())
		if !ok {
			return
		}
		record.Principal, record.Status = p.Username, out.Status
		// The client may be gone, but the call happened.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), appendTimeout)
		defer cancel()
		if err := rec.Sink.Append(ctx, *record); err != nil {
			rec.Log.ErrorContext(ctx, "append audit record failed", "error", err)
		}
	}
}

// Annotate sets the non-empty arguments on the record of the call ctx belongs to. Handlers use it for what the
// path does not carry: the namespace of a run that is addressed by id, the id of a worker just registered. It does
// nothing outside a wrapped handler.
func Annotate(ctx context.Context, namespace, pipeline, runID, workerID string) {
	record, ok := ctx.Value(recordKey{}).(*Record)
	if !ok {
		return
	}
	for dest, value := range map[*string]string{&record.Namespace: namespace, &record.Pipeline: pipeline, &record.RunID: runID, &record.WorkerID: workerID} {
		if value != "" {
			*dest = value
		}
	}
}

// routeOf returns the path of a ServeMux pattern ("POST /v1/runs/{runId}/cancel" gives "/v1/runs/{runId}/cancel").
func routeOf(pattern string) string {
	if _, path, found := strings.Cut(pattern, " "); found {
		return path
	}
	return pattern
}

func hostOf(remote string) string {
	host, _, err := net.SplitHostPort(remote)
	if err != nil {
		return remote
	}
	return host
}

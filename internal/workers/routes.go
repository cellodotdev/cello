package workers

import (
	"log/slog"
	"net/http"

	"github.com/cellodotdev/cello/internal/platform/auditx"
	"github.com/cellodotdev/cello/internal/platform/authn"
)

// Deps are the collaborators and settings of the worker protocol routes.
type Deps struct {
	Registry     Registry
	Queue        Queue
	Waker        *Waker
	Timing       Timing
	MaxBodyBytes int64
	// Payloads stores payloads passed by reference; nil when object storage is not configured.
	Payloads        PayloadStore
	MaxPayloadBytes int64            // largest payload accepted by reference
	Metrics         *Metrics         // may be nil
	BareTasks       bool             // POST /v1/tasks queues tasks; off outside development
	Audit           *auditx.Recorder // may be nil
	Log             *slog.Logger
}

type route struct {
	pattern string
	handler http.HandlerFunc
}

// routes lists the worker protocol routes; http.ServeMux cannot list its patterns, and the contract test
// compares them with the OpenAPI file.
func routes(d Deps) []route {
	return []route{
		{"POST /v1/workers", authn.Require(d.Audit.Wrap(registerHandler(d)))},
		{"GET /v1/workers", authn.Require(listWorkersHandler(d))},
		{"DELETE /v1/workers/{workerId}", d.Audit.Wrap(ownWorker(d, deregisterHandler(d.Registry, d.Log)))},
		{"POST /v1/workers/{workerId}/drain", d.Audit.Wrap(ownWorker(d, drainHandler(d)))},
		{"POST /v1/workers/{workerId}/heartbeat", ownWorker(d, heartbeatHandler(d))},
		{"POST /v1/workers/{workerId}/poll", ownWorker(d, pollHandler(d))},
		{"POST /v1/workers/{workerId}/tasks/{taskId}/result", ownWorker(d, resultHandler(d))},
		{"GET /v1/workers/{workerId}/tasks/{taskId}/input", ownWorker(d, taskInputHandler(d))},
		{"PUT /v1/workers/{workerId}/tasks/{taskId}/output", ownWorker(d, taskOutputHandler(d))},
		{"POST /v1/tasks", authn.Require(d.Audit.Wrap(enqueueHandler(d)))},
		{"GET /v1/tasks/{taskId}", authn.Require(getTaskHandler(d))},
	}
}

// Routes registers the worker protocol v1 endpoints on mux.
func Routes(mux *http.ServeMux, d Deps) {
	for _, r := range routes(d) {
		mux.HandleFunc(r.pattern, r.handler)
	}
}

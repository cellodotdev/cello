package pipelines

import (
	"log/slog"
	"net/http"

	"github.com/cellodotdev/cello/internal/platform/auditx"
	"github.com/cellodotdev/cello/internal/platform/authn"
)

// Deps are the collaborators and settings of the orchestrator API routes.
type Deps struct {
	Pipelines    Lister
	Runs         RunLister
	Trigger      RunTrigger
	Control      RunController
	Tasks        RunTasks
	TaskReader   RunTaskReader
	Queues       QueueReader
	Events       EventLister
	MaxBodyBytes int64
	// Payloads stores trigger inputs larger than MaxBodyBytes; nil when object storage is not configured.
	Payloads        PayloadStore
	MaxPayloadBytes int64            // largest trigger input accepted by reference
	Metrics         *Metrics         // may be nil
	Spans           SpanRecorder     // may be nil
	Audit           *auditx.Recorder // may be nil
	TriggerLimit    Limiter          // limits triggers per caller; nil: unlimited
	Log             *slog.Logger
}

type route struct {
	pattern string
	handler http.HandlerFunc
}

// routes lists the API routes; http.ServeMux cannot list its patterns, and the contract test compares them
// with the OpenAPI file.
func routes(d Deps) []route {
	return []route{
		{"GET /v1/pipelines", authn.Require(listHandler(d))},
		{"GET /v1/pipelines/{namespace}/{name}", authn.Require(pipelineHandler(d))},
		{"GET /v1/queues", authn.Require(queuesHandler(d))},
		{"GET /v1/runs", authn.Require(runsHandler(d))},
		{"POST /v1/pipelines/{namespace}/{name}/runs", authn.Require(d.Audit.Wrap(d.limited(triggerHandler(d))))},
		{"GET /v1/runs/{runId}", authn.Require(getRunHandler(d))},
		{"GET /v1/runs/{runId}/events", authn.Require(eventsHandler(d))},
		{"GET /v1/runs/{runId}/tasks", authn.Require(listRunTasksHandler(d))},
		{"POST /v1/runs/{runId}/cancel", authn.Require(d.Audit.Wrap(cancelRunHandler(d)))},
		{"POST /v1/runs/{runId}/retry", authn.Require(d.Audit.Wrap(retryRunHandler(d)))},
	}
}

// Routes registers GET /v1/pipelines, GET /v1/pipelines/{namespace}/{name}, GET /v1/runs, POST /v1/pipelines/{namespace}/{name}/runs,
// GET /v1/runs/{runId}, GET /v1/runs/{runId}/events, GET /v1/runs/{runId}/tasks, GET /v1/queues, POST /v1/runs/{runId}/cancel and POST /v1/runs/{runId}/retry on mux.
func Routes(mux *http.ServeMux, d Deps) {
	for _, r := range routes(d) {
		mux.HandleFunc(r.pattern, r.handler)
	}
}

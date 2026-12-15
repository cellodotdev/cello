# 0008. Metrics and tracing

- Status: Accepted
- Date: 2026-12-05

## Context

An operator must be able to tell from metrics, logs and traces alone whether the engine is healthy, which schedules are late, how deep and old each queue is, and which runs and tasks failed and why. That needs a metrics library, a tracing stack, and one set of names and labels that dashboards and alerts can rely on.

## Decision

| Area | Decision | Rationale |
| --- | --- | --- |
| Metrics library | `github.com/prometheus/client_golang`, promoted from indirect to direct at the version controller-runtime selects (`v1.24.0`). Metrics are registered in controller-runtime's registry, so there is one `/metrics` on `METRICS_ADDR`. Rejected: a hand-written exposition encoder. | An encoder means owning counters, histograms and the text format, plus a second endpoint or a bridge next to controller-runtime's own metrics. |
| Tracing stack | OpenTelemetry Go SDK `v1.48.0` (`go.opentelemetry.io/otel`, `/sdk`, `/trace`, `/exporters/otlp/otlptrace/otlptracehttp`), OTLP over HTTP. Rejected: a standard-library `traceparent` parser with a hand-written OTLP/HTTP JSON exporter. | The hand-written exporter has no dependency but owns batching, retries and the wire encoding. |
| Durable spans | Runs, stages and deliveries outlive a process, so span ids are stored (`runs.traceparent`) or derived (stage, delivery) and a span is exported when its work ends, with stored start and end times. The SDK is driven through a custom `IDGenerator`. | A span must be a parent before it ends and must survive an orchestrator restart. |
| Confinement | Only `internal/platform/tracing` imports OpenTelemetry; only `internal/app` imports controller-runtime's registry. Modules take a `prometheus.Registerer` and see trace context as plain strings. | Keeps the dependency replaceable and the module boundaries of ADR-0001. |
| Naming | Prefix `cello_`; snake_case; base units in the name (`_seconds`, `_bytes`); counters end in `_total`; timestamps are `_timestamp_seconds` gauges; `_info` gauges are always 1. | Prometheus naming conventions. |
| Cardinality | Allowed labels are `namespace`, `pipeline`, `trigger`, `state`, `status`, `task_name`, `reason`, `lifecycle`, `route`, `method`, `code`, `channel`, `collector` and the three of `cello_build_info` (`version`, `commit`, `go_version`). Never a run, task or worker id, an error text or a raw URL path. `route` is the `http.ServeMux` pattern without its method, or `unmatched`. `method` is a standard HTTP method or `other`. | Bounded series count regardless of traffic. |
| `namespace` label | The pipeline's namespace, as kube-state-metrics labels objects. Scrapers must set `honor_labels: true` (ServiceMonitor `honorLabels: true`); otherwise Prometheus renames it `exported_namespace`. | Matches the label names in the epic's issues. |
| Spans | Names `run <pipeline>`, `stage <stage>`, `task <task name>`; attributes prefixed `cello.`. Ids (`cello.run.id`, `cello.task.id`, `cello.worker.id`) are allowed on spans and in logs, never on metrics. | A run's trace is found with TraceQL on `cello.run.id`. |

## Consequences

- Four direct OpenTelemetry modules and their transitive set, which includes `go.opentelemetry.io/proto/otlp`, `google.golang.org/grpc`, `google.golang.org/protobuf` and `github.com/cenkalti/backoff`.
- The SDK reads the standard `OTEL_*` variables itself, the one exception to "configuration only in `internal/platform/config`".
- `Desc`-level metric names become an operator contract that a reference test (`docs/observability.md` against the registered collectors) guards.

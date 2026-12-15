# Observability reference

What the orchestrator exports: metrics on `METRICS_ADDR` (`/metrics`, default `:8082`), JSON logs on stdout, spans over OTLP/HTTP when `OTEL_EXPORTER_OTLP_ENDPOINT` is set, and the history of each run at `GET /v1/runs/{runId}/events`. Names, labels and their cardinality rules are decided in [ADR-0008](adr/0008-metrics-and-tracing.md). Dashboards live in `charts/cello/files/dashboards`.

## Metrics

Scrape the metrics port with `honor_labels: true` (ServiceMonitor `honorLabels: true`). The `namespace` label of the run, schedule and pipeline series is the pipeline's namespace, as kube-state-metrics labels objects; without `honor_labels` Prometheus renames it to `exported_namespace`.

Series marked "snapshot" in their meaning are read from Postgres every `METRICS_REFRESH_INTERVAL` (default 1m) by the leader only, so they are absent on other replicas and move at most once per interval. A failing refresh keeps the previous values and shows up in the Collectors family. A snapshot gauge exists only for names that have open work or workers: it disappears when the last task or worker of a task name is gone.

Histogram buckets (seconds): schedule delay 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 900; run duration 1, 5, 15, 60, 300, 900, 1800, 3600, 7200, 14400; task queue wait 0.01, 0.05, 0.25, 1, 5, 15, 60, 300, 900, 3600; task execution 0.05, 0.25, 1, 5, 15, 60, 300, 900, 3600; engine tick 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10; HTTP request 0.005, 0.025, 0.1, 0.5, 1, 5, 10, 30.

### Runs

| Name | Type | Labels | Unit | Meaning |
| --- | --- | --- | --- | --- |
| `cello_runs_started_total` | counter | `namespace`, `pipeline`, `trigger` | runs | Runs started. `trigger` is `schedule` or `api`. A retried run is not counted again. |
| `cello_runs_finished_total` | counter | `namespace`, `pipeline`, `trigger`, `state` | runs | Run endings. `state` is `succeeded`, `failed` or `cancelled`. A retried run counts once per ending. |
| `cello_run_duration_seconds` | histogram | `namespace`, `pipeline`, `state` | seconds | Time from the start of a run to its ending. |
| `cello_runs_running` | gauge | `namespace`, `pipeline` | runs | Runs in state `running` (snapshot). |
| `cello_runs_oldest_running_start_timestamp_seconds` | gauge | `namespace`, `pipeline` | Unix seconds | Start time of the pipeline's oldest running run (snapshot). Absent when no run is running. A retried run keeps its original start. |

### Schedules

| Name | Type | Labels | Unit | Meaning |
| --- | --- | --- | --- | --- |
| `cello_schedule_next_run_timestamp_seconds` | gauge | `namespace`, `pipeline` | Unix seconds | Next schedule tick of the pipeline (snapshot). A value in the past means the tick is late. Absent for a suspended pipeline or one without a schedule. |
| `cello_pipeline_last_success_timestamp_seconds` | gauge | `namespace`, `pipeline` | Unix seconds | Finish time of the pipeline's latest successful run (snapshot). Absent until one succeeded. |
| `cello_schedule_delay_seconds` | histogram | `namespace`, `pipeline` | seconds | How late a scheduled run started: schedule tick to the engine starting the run (buckets 0.5 s to 15 min). Observed on the leader; the SLO of [`slo.md`](slo.md) counts the runs that start within 60 s. |
| `cello_schedule_ticks_skipped_total` | counter | `namespace`, `pipeline` | ticks | Schedule ticks consumed without a run because the previous run was still running and the concurrency policy forbids overlap. |
| `cello_pipeline_accepted` | gauge | `namespace`, `pipeline` | none | 1 when the orchestrator accepted the pipeline's spec, 0 when it rejected it (condition `Accepted`). Set by the leader's reconciler; removed with the pipeline. |

### Tasks

| Name | Type | Labels | Unit | Meaning |
| --- | --- | --- | --- | --- |
| `cello_tasks_enqueued_total` | counter | `task_name` | tasks | Tasks put in the queue, by stages and by `POST /v1/tasks`. |
| `cello_tasks_completed_total` | counter | `task_name`, `status` | tasks | Tasks that reached a final state. `status` is `succeeded`, `failed` or `cancelled`. |
| `cello_task_execution_seconds` | histogram | `task_name` | seconds | Time from a task's assignment to the worker's result or its timeout. |
| `cello_task_attempts_total` | counter | `task_name`, `reason` | deliveries | Counted deliveries by how they ended: `succeeded`, `handler_failure` (failed result or counted retry), `lost_worker` (the worker's session was lost or expired), `timeout`. Uncounted retries, deregistrations and cancellations are not attempts. |
| `cello_tasks_released_total` | counter | `task_name`, `reason` | tasks | Assigned tasks taken back from a worker. `reason` is `session_lost` (a heartbeat did not list the task), `deregistered` or `expired` (the worker went silent). |

### Queues

Queue series are per task name: queue series aggregate all scopes of a task name, so two pipelines whose stages share a name add up.

| Name | Type | Labels | Unit | Meaning |
| --- | --- | --- | --- | --- |
| `cello_tasks` | gauge | `task_name`, `state` | tasks | Open tasks (snapshot). `state` is `queued` or `assigned`; finished tasks are in the counters. |
| `cello_queue_oldest_queued_age_seconds` | gauge | `task_name` | seconds | Age of the oldest queued task that is claimable now (snapshot); 0 when none is. A growing value with no workers or no free capacity is a stuck queue. |
| `cello_task_queue_wait_seconds` | histogram | `task_name` | seconds | Time from a task becoming claimable (its last move to `queued`, or its not-before time) to a worker claiming it. |

### Workers

| Name | Type | Labels | Unit | Meaning |
| --- | --- | --- | --- | --- |
| `cello_workers_registered` | gauge | `task_name` | workers | Registered workers (snapshot). A worker that serves several task names counts under each. |
| `cello_workers_capacity` | gauge | `task_name` | tasks | Sum of the capacity of the registered workers of the task name (snapshot). |
| `cello_workers_active_tasks` | gauge | `task_name` | tasks | Tasks currently assigned for the task name (snapshot). |
| `cello_worker_registrations_total` | counter | `task_name`, `lifecycle` | workers | Worker registrations. `lifecycle` is `long-running` or `single-task`. |
| `cello_worker_deregistrations_total` | counter | `task_name`, `lifecycle` | workers | Workers that left on purpose, including a single-task worker that reported its result. |
| `cello_worker_expirations_total` | counter | `task_name`, `lifecycle` | workers | Workers removed after `WORKER_TIMEOUT` of silence. |
| `cello_polls_in_flight` | gauge | none | polls | Poll requests held open by this replica right now. |

### Managed workers

Set by the leader's autoscaler for stages with a Deployment-mode `worker` block, after a pass that succeeded; a stage that loses its `worker` block, or a deleted pipeline, drops out at the next pass. The `namespace` label is the pipeline's namespace.

| Name | Type | Labels | Unit | Meaning |
| --- | --- | --- | --- | --- |
| `cello_worker_replicas_desired` | gauge | `namespace`, `pipeline`, `task_name` | pods | Replicas the autoscaler set on the stage's managed Deployment. |
| `cello_worker_replicas_available` | gauge | `namespace`, `pipeline`, `task_name` | pods | `status.availableReplicas` of that Deployment. |
| `cello_worker_replicas_max` | gauge | `namespace`, `pipeline`, `task_name` | pods | Declared `worker.replicas.max` of the stage. |
| `cello_worker_queued_tasks` | gauge | `namespace`, `pipeline`, `task_name` | tasks | Queued tasks of the stage's queue, as the autoscaler saw them. |

### Engine

| Name | Type | Labels | Unit | Meaning |
| --- | --- | --- | --- | --- |
| `cello_engine_tick_duration_seconds` | histogram | none | seconds | Duration of one engine pass. |
| `cello_engine_tick_errors_total` | counter | none | errors | Errors the engine logged and left for the next pass to repeat. |
| `cello_engine_last_tick_timestamp_seconds` | gauge | none | Unix seconds | When the engine last finished a pass. Stops advancing when the engine is stuck or this replica is not the leader. |

### Leader election

Exported by controller-runtime, not by Cello, so the name has no `cello_` prefix. The gauge exists only when `LEADER_ELECTION` is on.

| Name | Type | Labels | Unit | Meaning |
| --- | --- | --- | --- | --- |
| `leader_election_master_status` | gauge | `name` | none | 1 on the replica that holds the Lease `<fullname>-leader`, 0 on the others. |

### HTTP

| Name | Type | Labels | Unit | Meaning |
| --- | --- | --- | --- | --- |
| `cello_http_requests_total` | counter | `route`, `method`, `code` | requests | Requests by route pattern (for example `/v1/runs/{runId}`, or `unmatched`), method (a standard method or `other`) and status code. |
| `cello_http_request_duration_seconds` | histogram | `route`, `method`, `code` | seconds | Request duration. Held worker polls last up to `POLL_TIMEOUT`; exclude `/v1/workers/{workerId}/poll` when looking at latency. |

### Database

| Name | Type | Labels | Unit | Meaning |
| --- | --- | --- | --- | --- |
| `cello_db_connections_open` | gauge | none | connections | Open connections, in use and idle. |
| `cello_db_connections_in_use` | gauge | none | connections | Connections in use. |
| `cello_db_connections_idle` | gauge | none | connections | Idle connections. |
| `cello_db_connections_max_open` | gauge | none | connections | Configured maximum (`DB_MAX_OPEN_CONNS`). `in_use` at the maximum with waits is pool exhaustion. |
| `cello_db_connections_wait_count_total` | counter | none | requests | Requests that had to wait for a free connection. |
| `cello_db_connections_wait_duration_seconds_total` | counter | none | seconds | Total time requests waited for a free connection. |
| `cello_db_listen_reconnects_total` | counter | `channel` | reconnects | Times a LISTEN connection was lost. `channel` is `cello_tasks` or `cello_runs`. |

### Build

| Name | Type | Labels | Unit | Meaning |
| --- | --- | --- | --- | --- |
| `cello_build_info` | gauge | `version`, `commit`, `go_version` | none | Always 1; the labels describe the running binary. `unknown` when the build has no module version or VCS revision. |

### Collectors

| Name | Type | Labels | Unit | Meaning |
| --- | --- | --- | --- | --- |
| `cello_collector_last_success_timestamp_seconds` | gauge | `collector` | Unix seconds | Last successful refresh of a snapshot family. `collector` is `runs` or `queue`. |
| `cello_collector_failures_total` | counter | `collector` | failures | Failed refreshes. |

### Metrics from other exporters

Used by the alert rules; exported by Prometheus and kube-state-metrics, not by cello.

| Name | Type | Labels | Unit | Meaning |
| --- | --- | --- | --- | --- |
| `up` | gauge | `job`, `instance`, `namespace`, `pod` | none | 1 when Prometheus scraped the target, 0 when the scrape failed. `namespace` and `pod` come from the scrape configuration (the dev `kubernetes-pods` job sets them; a ServiceMonitor does the same). |
| `kube_deployment_status_replicas_available` | gauge | `namespace`, `deployment` | replicas | Replicas of a Deployment that are available (kube-state-metrics). |
| `kube_pod_status_ready` | gauge | `namespace`, `pod`, `condition` | none | 1 for the `condition` that holds for the pod, `true` or `false` (kube-state-metrics). |

The alerts that use them are in the [alert catalog](alerts/catalog.md).

## Logs

One JSON object per line on stdout. Keys are `snake_case`. These nine correlation fields are added to every line logged while the thing they identify is known:

| Field | Meaning | Lines that carry it |
| --- | --- | --- |
| `request_id` | `X-Request-Id` of the request, or a generated 32-character id; also returned in the response header | `http request` and everything logged while serving the request |
| `run_id` | Run id | `run started`, `stage queued`, `run succeeded`, `run failed`, `run cancelled`, `run triggered`, `run retried`, and every task line of a run task |
| `namespace` | Namespace of the pipeline | as `run_id` |
| `pipeline` | Name of the pipeline | as `run_id` |
| `stage` | Stage name; for task lines of a run, the task name | `stage queued`, and the task lines of a run task |
| `task_id` | Task id | `task claimed`, `task reported`, `task released`, and request lines of `.../tasks/{taskId}/...` |
| `task_name` | Task name | `task claimed`, `task reported`, `task released` |
| `worker_id` | Worker id | `worker registered`, `worker deregistered`, `worker expired`, `task claimed`, `task reported`, `task released`, and every request line of `/v1/workers/{workerId}/...` |
| `attempt` | Counted delivery number of the task, 1-based | `task claimed`, `task reported`, `task released` |

Other keys of the lifecycle lines: `worker registered` has `worker_name`, `task_names`, `capacity`, `lifecycle`; `worker deregistered` has `released` (tasks given back); `worker expired` has `worker_name`; task lines of a run have `stage_index` and `batch_index`; `task reported` has `status` (what the worker reported), `state` (the task's new state), `duration_ms` and `error`; `task released` has `reason` and `state`; `run succeeded`/`run failed` have `error` for a failure; `http request` has `method`, `path`, `status`, `duration_ms`.

## Traces

Set `OTEL_EXPORTER_OTLP_ENDPOINT` to export. Trace context is stored and handed to workers even when export is off. A trigger request with a valid `traceparent` header joins the caller's trace. Find a run's trace with TraceQL: `{ span.cello.run.id = "<id>" }`. Ids are allowed on spans and in logs, never on metrics.

| Span | Parent | Attributes |
| --- | --- | --- |
| `run <pipeline>` | the caller's span when the trigger carried a `traceparent`, else none | `cello.namespace`, `cello.pipeline`, `cello.run.id`, `cello.run.trigger`, `cello.run.state` |
| `stage <stage>` (only for stages with tasks) | the run span | `cello.namespace`, `cello.pipeline`, `cello.run.id`, `cello.stage.name`, `cello.stage.index`, `cello.stage.tasks`, `cello.stage.failed_tasks` |
| `task <task name>` (one per delivery that ended with a result or a timeout) | the stage span | `cello.namespace`, `cello.pipeline`, `cello.run.id`, `cello.stage.index`, `cello.task.id`, `cello.task.name`, `cello.task.attempt`, `cello.task.batch_index`, `cello.worker.id`, `cello.task.state` |

Spans are exported when their work ends, with their stored start and end times. Deliveries that end by release or cancellation have no span; they appear in the logs and the run's events. A retried run gets a new run span in the same trace.

## Run events

`GET /v1/runs/{runId}/events?after=<seq>&limit=<n>` returns the history of a run in `seq` order (see the OpenAPI document). Details never contain task inputs, outputs or object keys.

| Type | Written when | Detail keys |
| --- | --- | --- |
| `run_started` | a run starts | `trigger` (`schedule`, `api`), `scheduled_at` (schedule only) |
| `stage_queued` | a stage's tasks are queued, or a stage completes without tasks | `stage`, `stage_index`, `tasks` |
| `task_assigned` | a worker claims a task | `task_id`, `stage`, `stage_index`, `batch_index`, `attempt`, `worker_id` |
| `task_released` | a task is taken back from a worker | the task keys, `worker_id`, `reason` (`session_lost`, `deregistered`, `expired`), `state` (`queued`, `failed`) |
| `task_retried` | a failed or retried task goes back to the queue | the task keys, `error`, `not_before` when delayed |
| `task_failed` | a task ends failed (a final failed result, a timeout without attempts left, or a lost worker) | the task keys, `error` |
| `run_finished` | a run ends | `state`, `failed_tasks`, `error` for a failed run |
| `run_retried` | a failed run is retried | `stage_index` |

The task keys are `task_id`, `stage`, `stage_index`, `batch_index` and `attempt`.

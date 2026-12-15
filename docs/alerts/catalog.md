# Alert catalog

The alert rules ship in `charts/cello` as one `PrometheusRule`. Alert names are stable identifiers that values, tests and runbooks refer to; a name is never reused for another meaning. Metric names and labels are in [observability.md](../observability.md).

## Severity policy

Two levels, set per alert and changeable per environment with `alerts.severity.<name>`.

| Severity | Meaning | Delivery | First action |
| --- | --- | --- | --- |
| `critical` | Work has stopped for every pipeline, or the control plane is down. | Pages the on-call engineer. | Acknowledge, open the alert's runbook and start its Diagnosis at once. |
| `warning` | One pipeline or queue is degraded, or a signal is blind. | Raises a notification in the team channel without paging. | Open the runbook within one working day and either fix the cause or tune the threshold. |

## Conventions

- Every alert carries the labels `severity` and `namespace` (the release namespace, which the Prometheus Operator's routing needs), and the labels its expression aggregates by (`pipeline`, `task_name`, `deployment`, `pod`, `collector`, `channel`). A rule label overrides the same label of the series, so every `pipeline`-scoped alert also carries `pipeline_namespace`, the pipeline's own namespace. No alert carries a run, task or worker id.
- Every alert carries the annotations `summary`, `description` and `runbook_url` (`<alerts.runbookBaseUrl>/<AlertName>.md`).
- Expressions use two selector placeholders. `<pods>` is `pod=~"<fullname>-[a-z0-9]+-[a-z0-9]+"`, the orchestrator's pods. `<target>` is `namespace="<release namespace>",<pods>`. Series whose `namespace` is the pipeline's (`cello_runs_*`, `cello_run_*`, `cello_schedule_*`, `cello_pipeline_*`) are selected with `<pods>` only; every other series is selected with `<target>`.
- One tunable threshold per alert. The `for` duration, range windows and minimum-sample guards (`>= 3`, `> 0.05` requests per second) are fixed parts of the expression. Eight alerts have no threshold.
- Every alert has a fixture in `charts/cello/tests/alerts` with a firing and a silent case; `make alerts-test` fails otherwise.
- Limits: `increase()` does not see the first sample of a new series, so the first event of a new series is missed; two releases with the same fullname scraped by one Prometheus share the `pipeline`-scoped alerts.

## Toggling and tuning

Each environment sets these keys in its values file (`helm install -f`); all of them are validated by `values.schema.json`.

| Key | Effect | Example |
| --- | --- | --- |
| `alerts.enabled` | Renders the `PrometheusRule` at all (needs the Prometheus Operator CRDs). | `alerts: {enabled: false}` |
| `alerts.labels` | Extra labels on the `PrometheusRule`, for the Operator's `ruleSelector`. | `alerts: {labels: {release: prometheus}}` |
| `alerts.runbookBaseUrl` | Base of every `runbook_url` annotation, without a trailing slash. | `alerts: {runbookBaseUrl: https://wiki.example.com/cello}` |
| `alerts.groups.<group>.enabled` | Leaves out every alert of a group (`availability`, `engine`, `schedules`, `runs`, `queues`, `workers`, `database`, `slo`). | `alerts: {groups: {database: {enabled: false}}}` |
| `alerts.disabled` | Leaves out single alerts by name. | `alerts: {disabled: [CelloDatabaseListenReconnects]}` |
| `alerts.thresholds.<name>` | The alert's threshold; the defaults are the catalog's. | `alerts: {thresholds: {CelloDatabasePoolSaturated: 0.8}}` |
| `alerts.slo.targets.<objective>` | The objective's target as a fraction (`scheduleDelay`, `queueWait`, `runSuccess`); the burn rate expressions and the error budget records use it. See [`../slo.md`](../slo.md). | `alerts: {slo: {targets: {runSuccess: 0.995}}}` |
| `alerts.severity.<name>` | `critical` or `warning`. | `alerts: {severity: {CelloDatabasePoolSaturated: critical}}` |

On the command line Helm's `--set` turns `0.5` into a string, which the schema rejects; use `--set-json alerts.thresholds.<name>=0.5` or a values file for decimals.

## Per-pipeline overrides

`alerts.pipelines` retunes or opts out single pipelines of the alerts with scope `pipeline` or `task`. Release-scoped alerts cannot be overridden. An entry is keyed by `<namespace>/<pipeline>`:

```yaml
alerts:
  pipelines:
    shop/orders:
      taskNames: [fetch-orders, score-orders]   # the pipeline's stage names
      thresholds: {CelloQueueBacklog: 500, CelloNoRecentSuccess: 86400}
      disabled: [CelloRunFailureRate]
```

- `disabled` opts the pipeline out of the alert: the generic rule excludes it. A `pipeline`-scoped rule excludes the pair of namespace and pipeline; a `task`-scoped rule excludes the pipeline's task names.
- `thresholds` excludes the pipeline from the generic rule and adds a dedicated rule with the same name, `for`, severity and annotations and the pipeline's threshold. A dedicated rule carries the labels `pipeline` and `pipeline_namespace`.
- `taskNames` is required for task-scoped alerts: queue and worker series carry the task name only, no pipeline label (until queues are scoped to pipelines), so the stage names are the only link.
- A key that is not `<namespace>/<pipeline>`, an unknown alert, a release-scoped alert, a threshold for an alert without one, or a task-scoped alert without `taskNames` fails the render with a message that names the entry.
- Two pipelines that share a stage name share its queue; excluding one excludes the stage name for both.

## cello.availability

| Alert | Expression | Threshold | For | Severity | Scope |
| --- | --- | --- | --- | --- | --- |
| `CelloOrchestratorUnavailable` | `max by (namespace, deployment) (kube_deployment_status_replicas_available{namespace="<namespace>",deployment="<fullname>"}) < 1` | none | 5m | critical | release |
| `CelloOrchestratorNotReady` | `max by (namespace, pod) (kube_pod_status_ready{<target>,condition="true"}) == 0` | none | 5m | warning | release |
| `CelloMetricsTargetDown` | `max by (namespace, pod) (up{<target>}) == 0 or absent(up{<target>})` | none | 10m | warning | release |

## cello.engine

| Alert | Expression | Threshold | For | Severity | Scope |
| --- | --- | --- | --- | --- | --- |
| `CelloEngineTickStalled` | `min(timestamp(cello_engine_last_tick_timestamp_seconds{<target>}) - cello_engine_last_tick_timestamp_seconds{<target>}) > 30` | 30 s | 5m | critical | release |
| `CelloNoLeader` | `max(leader_election_master_status{<target>}) < 1` | none | 2m | critical | release |
| `CelloEngineErrors` | `sum(increase(cello_engine_tick_errors_total{<target>}[5m])) > 0` | 0 errors per 5m | 10m | warning | release |
| `CelloQueueStatsStale` | `time() - max by (collector) (cello_collector_last_success_timestamp_seconds{<target>}) > 600` | 600 s | 5m | warning | release |
| `CelloHttp5xxRate` | `(sum(rate(cello_http_requests_total{<target>,route!~"/healthz\|/readyz",code=~"5.."}[10m])) / sum(rate(cello_http_requests_total{<target>,route!~"/healthz\|/readyz"}[10m]))) > 0.05 and sum(rate(cello_http_requests_total{<target>,route!~"/healthz\|/readyz"}[10m])) > 0.05` | 0.05 (fraction) | 5m | critical | release |

`CelloEngineTickStalled` measures the age of the tick at scrape time (`timestamp()` minus the gauge), so the gap between a scrape and the rule evaluation does not count; the freshest pod wins, because a replica that is not the leader exports 0. `CelloNoLeader` reads the gauge that controller-runtime exports for the Lease: 1 on the replica that holds it, 0 on the others. There is no series when leader election is off or no pod is scraped; `CelloOrchestratorUnavailable` covers the second case. `CelloHttp5xxRate` leaves out the probe routes `/healthz` and `/readyz`: a failing readiness check is the business of `CelloOrchestratorNotReady`.

## cello.schedules

| Alert | Expression | Threshold | For | Severity | Scope |
| --- | --- | --- | --- | --- | --- |
| `CelloScheduleOverdue` | `time() - max by (namespace, pipeline) (cello_schedule_next_run_timestamp_seconds{<pods>}) > 900` | 900 s | 5m | warning | pipeline |
| `CelloNoRecentSuccess` | `(time() - max by (namespace, pipeline) (cello_pipeline_last_success_timestamp_seconds{<pods>}) > 3600) and on (namespace, pipeline) max by (namespace, pipeline) (cello_schedule_next_run_timestamp_seconds{<pods>})` | 3600 s | 5m | warning | pipeline |

`CelloNoRecentSuccess` covers scheduled, unsuspended pipelines that have succeeded at least once.

## cello.runs

| Alert | Expression | Threshold | For | Severity | Scope |
| --- | --- | --- | --- | --- | --- |
| `CelloRunFailureRate` | `(sum by (namespace, pipeline) (increase(cello_runs_finished_total{<pods>,state="failed"}[1h])) / sum by (namespace, pipeline) (increase(cello_runs_finished_total{<pods>}[1h]))) > 0.25 and sum by (namespace, pipeline) (increase(cello_runs_finished_total{<pods>}[1h])) >= 3` | 0.25 (fraction) | 5m | warning | pipeline |
| `CelloRunStuck` | `time() - min by (namespace, pipeline) (cello_runs_oldest_running_start_timestamp_seconds{<pods>}) > 7200` | 7200 s | 5m | warning | pipeline |
| `CelloPipelineNotAccepted` | `max by (namespace, pipeline) (cello_pipeline_accepted{<pods>}) == 0` | none | 10m | warning | pipeline |

`CelloRunStuck` counts a retried run from its original start.

## cello.queues

| Alert | Expression | Threshold | For | Severity | Scope |
| --- | --- | --- | --- | --- | --- |
| `CelloQueueBacklog` | `max by (task_name) (cello_tasks{<target>,state="queued"}) > 50` | 50 tasks | 30m | warning | task |
| `CelloQueueOldestAge` | `max by (task_name) (cello_queue_oldest_queued_age_seconds{<target>}) > 1800` | 1800 s | 10m | warning | task |
| `CelloTaskRetryRate` | `(sum by (task_name) (increase(cello_task_attempts_total{<target>,reason!="succeeded"}[1h])) / sum by (task_name) (increase(cello_task_attempts_total{<target>}[1h]))) > 0.25 and sum by (task_name) (increase(cello_task_attempts_total{<target>,reason!="succeeded"}[1h])) >= 3` | 0.25 (fraction) | 5m | warning | task |
| `CelloTaskFailures` | `sum by (task_name) (increase(cello_tasks_completed_total{<target>,status="failed"}[1h])) >= 3` | 3 failures per hour | 5m | warning | task |

## cello.workers

| Alert | Expression | Threshold | For | Severity | Scope |
| --- | --- | --- | --- | --- | --- |
| `CelloQueuedWithoutWorkers` | `max by (task_name) (cello_tasks{<target>,state="queued"}) > 0 unless on (task_name) max by (task_name) (cello_workers_registered{<target>}) > 0` | none | 5m | warning | task |
| `CelloWorkerExpirations` | `sum by (task_name) (increase(cello_worker_expirations_total{<target>}[10m])) > 3` | 3 workers per 10m | 5m | warning | task |
| `CelloWorkerDeploymentUnavailable` | `max by (namespace, pipeline, task_name) (cello_worker_replicas_desired{<pods>}) > 0 unless on (namespace, pipeline, task_name) max by (namespace, pipeline, task_name) (cello_worker_replicas_available{<pods>}) > 0` | none | 10m | warning | pipeline |
| `CelloWorkerAutoscalerAtMax` | `max by (namespace, pipeline, task_name) (cello_worker_replicas_desired{<pods>}) >= on (namespace, pipeline, task_name) max by (namespace, pipeline, task_name) (cello_worker_replicas_max{<pods>}) and on (namespace, pipeline, task_name) max by (namespace, pipeline, task_name) (cello_worker_queued_tasks{<pods>}) > 0` | none | 15m | warning | pipeline |

`CelloWorkerDeploymentUnavailable` and `CelloWorkerAutoscalerAtMax` read the autoscaler's gauges, which exist only for stages that run managed Deployments; they are per pipeline and honour `alerts.pipelines` opt-outs.

## cello.database

| Alert | Expression | Threshold | For | Severity | Scope |
| --- | --- | --- | --- | --- | --- |
| `CelloDatabasePoolSaturated` | `max by (pod) (cello_db_connections_in_use{<target>} / cello_db_connections_max_open{<target>}) > 0.9` | 0.9 (fraction) | 10m | warning | release |
| `CelloDatabaseListenReconnects` | `sum by (channel) (increase(cello_db_listen_reconnects_total{<target>}[15m])) > 3` | 3 per 15m | 5m | warning | release |

A database outage shows as `CelloOrchestratorNotReady`, because `/readyz` pings Postgres.

## cello.slo

The burn rate alerts of the service level objectives in [`../slo.md`](../slo.md). They read recording rules, which the same `PrometheusRule` carries in the group `cello.slo.records` (and which `alerts.groups.slo.enabled=false` removes together with the alerts): for each window `<W>` of `5m`, `30m`, `1h`, `6h` and `30d`,

| Record | Expression |
| --- | --- |
| `cello:slo_schedule_delay:error_ratio_rate<W>` | `1 - (sum(rate(cello_schedule_delay_seconds_bucket{<pods>,le="60"}[<W>])) / sum(rate(cello_schedule_delay_seconds_count{<pods>}[<W>])))` |
| `cello:slo_queue_wait:error_ratio_rate<W>` | `1 - (sum(rate(cello_task_queue_wait_seconds_bucket{<target>,le="300"}[<W>])) / sum(rate(cello_task_queue_wait_seconds_count{<target>}[<W>])))` |
| `cello:slo_run_success:error_ratio_rate<W>` | `sum by (namespace, pipeline) (rate(cello_runs_finished_total{<pods>,state="failed"}[<W>])) / sum by (namespace, pipeline) (rate(cello_runs_finished_total{<pods>,state=~"succeeded\|failed"}[<W>]))` |
| `cello:slo_<objective>:error_budget_remaining` | `1 - cello:slo_<objective>:error_ratio_rate30d{cello_release="<release namespace>/<fullname>"} / (1 - <target>)` |

Every record carries `cello_release="<release namespace>/<fullname>"`, so that two releases scraped by one Prometheus never read each other's ratios. Cancelled runs count as neither good nor bad.

| Alert | Expression | Threshold | For | Severity | Scope |
| --- | --- | --- | --- | --- | --- |
| `CelloScheduleDelayFastBurn` | `cello:slo_schedule_delay:error_ratio_rate1h{cello_release=<release>} > (6 * (1 - 0.99)) and cello:slo_schedule_delay:error_ratio_rate5m{cello_release=<release>} > (6 * (1 - 0.99))` | 6 (burn rate) | 2m | critical | release |
| `CelloScheduleDelaySlowBurn` | the same on the `6h` and `30m` records, `> (2 * (1 - 0.99))` | 2 (burn rate) | 15m | warning | release |
| `CelloQueueWaitFastBurn` | `cello:slo_queue_wait:error_ratio_rate1h{cello_release=<release>} > (6 * (1 - 0.95)) and cello:slo_queue_wait:error_ratio_rate5m{cello_release=<release>} > (6 * (1 - 0.95))` | 6 (burn rate) | 2m | critical | release |
| `CelloQueueWaitSlowBurn` | the same on the `6h` and `30m` records, `> (2 * (1 - 0.95))` | 2 (burn rate) | 15m | warning | release |
| `CelloRunSuccessFastBurn` | `cello:slo_run_success:error_ratio_rate1h{cello_release=<release>} > (6 * (1 - 0.99)) and on (namespace, pipeline) cello:slo_run_success:error_ratio_rate5m{cello_release=<release>} > (6 * (1 - 0.99))` | 6 (burn rate) | 2m | critical | pipeline |
| `CelloRunSuccessSlowBurn` | the same on the `6h` and `30m` records, `> (2 * (1 - 0.99))` | 2 (burn rate) | 15m | warning | pipeline |

The targets in the expressions are `alerts.slo.targets` (defaults 0.99, 0.95 and 0.99). The run success alerts honour `alerts.pipelines` opt-outs and per-pipeline thresholds like `CelloRunFailureRate`. The 30 day records need Prometheus to keep at least 30 days of data ([`../slo.md`](../slo.md)).

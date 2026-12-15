# CelloQueueBacklog

Severity: warning. Group: `cello.queues`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

More than 50 tasks of a task name (`task_name` label) have been queued for 30 minutes (`alerts.thresholds.CelloQueueBacklog`; `for: 30m`). Queues are global per task name.

## Impact

Runs that wait on this stage are delayed by the length of the queue.

## Diagnosis

1. Run `max by (task_name) (cello_tasks{namespace="<namespace>",state="queued"})`.
2. `cello_tasks` by `state`, `cello_workers_registered`, `cello_workers_capacity` and `cello_workers_active_tasks` for the task name: is capacity full?
3. `rate(cello_tasks_completed_total[5m])` against `rate(cello_tasks_enqueued_total[5m])`: does the queue grow or drain?
4. `GET /v1/workers` for the registered workers of the task name.

## Remediation

- Add workers or capacity for the task name.
- A burst that drains by itself: raise `alerts.thresholds.CelloQueueBacklog`, or per pipeline with an `alerts.pipelines` entry (`taskNames` and `thresholds`).
- No workers at all: follow `CelloQueuedWithoutWorkers`.
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloQueueBacklog`.

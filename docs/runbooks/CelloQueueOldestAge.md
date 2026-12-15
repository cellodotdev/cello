# CelloQueueOldestAge

Severity: warning. Group: `cello.queues`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

The oldest claimable queued task of a task name has waited more than 1800 s (`alerts.thresholds.CelloQueueOldestAge`; `for: 10m`).

## Impact

Runs that wait on this stage make no progress: workers are missing, full or paused.

## Diagnosis

1. Run `max by (task_name) (cello_queue_oldest_queued_age_seconds{namespace="<namespace>"})`.
2. `cello_task_queue_wait_seconds` shows how long claimed tasks waited before; compare it with the current age.
3. `cello_workers_capacity` against `cello_workers_active_tasks` for the task name: full workers claim nothing.
4. `cello_workers_registered`: no workers means nobody claims.
5. `kubectl get pipeline -n <pipeline-namespace> <pipeline> -o yaml`: `status.stages[].pausedUntil` shows a queue paused after provider throttling.

## Remediation

- Full workers: add capacity.
- Missing workers: follow `CelloQueuedWithoutWorkers`.
- A paused queue: wait for `pausedUntil`, or fix the provider throttling the worker reported.
- Tune with `alerts.thresholds.CelloQueueOldestAge`, or per pipeline with an `alerts.pipelines` entry (`taskNames` and `thresholds`).
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloQueueOldestAge`.

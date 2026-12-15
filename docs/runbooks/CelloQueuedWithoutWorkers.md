# CelloQueuedWithoutWorkers

Severity: warning. Group: `cello.workers`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

Tasks of a task name are queued and no worker is registered for it, for 5 minutes (`for: 5m`). The alert has no threshold.

## Impact

Nothing claims the queued tasks: runs that wait on the stage make no progress until a worker registers.

## Diagnosis

1. Run `max by (task_name) (cello_tasks{namespace="<namespace>",state="queued"}) > 0 unless on (task_name) max by (task_name) (cello_workers_registered{namespace="<namespace>"}) > 0`.
2. `cello_workers_registered`, `increase(cello_worker_registrations_total[1h])` and `increase(cello_worker_expirations_total[1h])` for the task name: did workers never register, or did they expire?
3. `GET /v1/workers` for the registered workers.
4. The worker Deployment or Job of the stage: `kubectl get pods` and the logs of its pods.

## Remediation

- Workers that do not run: fix their Deployment or Job (image, Secret, scheduling).
- Workers that cannot register: check the orchestrator URL they use and the worker logs.
- Workers that expire: follow `CelloWorkerExpirations`.
- A stage that is served only by single-task workers started on demand: opt out with an `alerts.pipelines` entry (`taskNames`, `disabled`).
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloQueuedWithoutWorkers`.

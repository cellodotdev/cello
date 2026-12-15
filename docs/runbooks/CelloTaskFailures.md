# CelloTaskFailures

Severity: warning. Group: `cello.queues`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

At least 3 tasks of a task name ended `failed` in the last hour (`alerts.thresholds.CelloTaskFailures`; `for: 5m`).

## Impact

Each failed task fails its run unless the stage tolerates failures; the pipeline's output is incomplete.

## Diagnosis

1. Run `sum by (task_name) (increase(cello_tasks_completed_total{namespace="<namespace>",status="failed"}[1h]))`.
2. `increase(cello_tasks_completed_total{status="failed"}[1h])` against `status="succeeded"`: the failure share.
3. `GET /v1/runs/{runId}/events` of recent failed runs: `task_failed` events carry the `error`.
4. The worker logs of the task name, filtered by `task_name` and `task_id`.

## Remediation

- Fix the handler or the data that makes tasks fail, then retry the failed runs with `POST /v1/runs/{runId}/retry`.
- Tune with `alerts.thresholds.CelloTaskFailures`, or per pipeline with an `alerts.pipelines` entry (`taskNames` and `thresholds`).
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloTaskFailures`.

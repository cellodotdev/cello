# CelloTaskRetryRate

Severity: warning. Group: `cello.queues`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

More than 25% of the counted deliveries of a task name in the last hour did not succeed, with at least 3 unsuccessful (`alerts.thresholds.CelloTaskRetryRate`; `for: 5m`). A delivery counts as unsuccessful when it ended `handler_failure`, `lost_worker` or `timeout`.

## Impact

Tasks are retried, which delays runs and wastes capacity; tasks that run out of attempts fail their run.

## Diagnosis

1. Run `sum by (reason) (increase(cello_task_attempts_total{task_name="<task>"}[1h]))`.
2. `sum by (reason) (increase(cello_tasks_released_total{task_name="<task>"}[1h]))`: `session_lost` and `expired` point at workers, not at handlers.
3. The worker logs of the task name: handler errors, restarts, out-of-memory kills.
4. `cello_task_execution_seconds` against the stage's timeout: `timeout` deliveries mean tasks run too long.

## Remediation

- `handler_failure`: fix the handler or its inputs.
- `lost_worker`: follow `CelloWorkerExpirations`.
- `timeout`: raise the stage's timeout or speed up the handler.
- Tune with `alerts.thresholds.CelloTaskRetryRate`, or per pipeline with an `alerts.pipelines` entry (`taskNames` and `thresholds`).
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloTaskRetryRate`.

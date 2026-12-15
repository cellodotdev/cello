# CelloRunStuck

Severity: warning. Group: `cello.runs`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

The oldest running run of a pipeline started more than 7200 s ago (`alerts.thresholds.CelloRunStuck`; `for: 5m`). A retried run counts from its original start.

## Impact

The pipeline holds a run that is not finishing; under `concurrencyPolicy: Forbid` its next scheduled run is skipped.

## Diagnosis

1. Run `time() - min by (namespace, pipeline) (cello_runs_oldest_running_start_timestamp_seconds)`; `cello_runs_running` gives the number of running runs.
2. `GET /v1/runs/{runId}` and `GET /v1/runs/{runId}/events` for the stuck run: which stage it is in and what the last event was.
3. `cello_tasks` and `cello_workers_registered` for the current stage's task name: queued tasks with no worker mean nobody serves the stage.
4. `cello_queue_oldest_queued_age_seconds` for the task name: the stage may also be paused after provider throttling (`status.stages[].pausedUntil` of the Pipeline).

## Remediation

- No worker for the stage: follow `CelloQueuedWithoutWorkers`.
- A worker that holds a task and never reports: restart the worker; the task is released when its session expires.
- A run that cannot finish: end it with `POST /v1/runs/{runId}/cancel`, then fix the cause. Set `spec.runTimeout` on the pipeline so that a run that exceeds it ends on its own.
- A pipeline whose runs are legitimately longer: set `alerts.pipelines` with `thresholds: {CelloRunStuck: <seconds>}`.
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloRunStuck`.

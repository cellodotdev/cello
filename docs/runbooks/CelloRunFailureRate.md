# CelloRunFailureRate

Severity: warning. Group: `cello.runs`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

More than 25% of the runs of a pipeline that finished in the last hour ended `failed`, with at least 3 runs finished (`alerts.thresholds.CelloRunFailureRate`; `for: 5m`).

## Impact

The pipeline's results are unreliable; failed runs deliver nothing downstream.

## Diagnosis

1. Run `sum by (namespace, pipeline) (increase(cello_runs_finished_total{state="failed"}[1h])) / sum by (namespace, pipeline) (increase(cello_runs_finished_total[1h]))`.
2. `sum by (state) (increase(cello_runs_finished_total[1h]))` for the pipeline.
3. `GET /v1/runs` for the failed runs and their `error`.
4. `GET /v1/runs/{runId}/events` for the `task_failed` events of a failed run: they carry the task's `error`.
5. The worker logs of the failing stage, filtered by `run_id`.

## Remediation

- A bug or bad input in a worker: fix it and retry the runs with `POST /v1/runs/{runId}/retry`.
- A dependency that is down (an API or database the stage calls): restore it and retry.
- Tune with `alerts.thresholds.CelloRunFailureRate`, or per pipeline with an `alerts.pipelines` entry (`thresholds`, `disabled`).
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloRunFailureRate`.

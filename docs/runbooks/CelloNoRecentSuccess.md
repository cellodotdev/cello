# CelloNoRecentSuccess

Severity: warning. Group: `cello.schedules`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

A scheduled, unsuspended pipeline that has succeeded at least once has not had a successful run for more than 3600 s (`alerts.thresholds.CelloNoRecentSuccess`; `for: 5m`).

## Impact

The pipeline's output is stale: its runs fail, never start, or take longer than the threshold.

## Diagnosis

1. Run `time() - max by (namespace, pipeline) (cello_pipeline_last_success_timestamp_seconds)`.
2. `sum by (state) (increase(cello_runs_finished_total[6h]))` for the pipeline shows whether runs end `failed` or `cancelled`; `cello_runs_running` shows whether one is running.
3. `GET /v1/runs` for the newest runs of the pipeline and their `state` and `error`.
4. Check whether the schedule is simply slower than the threshold (a daily pipeline needs a threshold above one day).

## Remediation

- Failing runs: follow `CelloRunFailureRate`; a run that does not end: `CelloRunStuck`; a run that does not start: `CelloScheduleOverdue`.
- A schedule slower than the threshold: set `alerts.pipelines` for the pipeline with `thresholds: {CelloNoRecentSuccess: <seconds>}`, or opt out with `disabled`.
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloNoRecentSuccess`.

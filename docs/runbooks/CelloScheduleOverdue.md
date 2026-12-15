# CelloScheduleOverdue

Severity: warning. Group: `cello.schedules`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

The next schedule tick of a pipeline (`namespace` and `pipeline`; `pipeline_namespace` is the pipeline's namespace) is more than 900 s in the past (`alerts.thresholds.CelloScheduleOverdue`; `for: 5m`). A tick in the past means the engine has not consumed it.

## Impact

The pipeline does not run on schedule. Other pipelines are likely affected too when the engine is the cause.

## Diagnosis

1. Run `time() - max by (namespace, pipeline) (cello_schedule_next_run_timestamp_seconds)`.
2. `cello_engine_last_tick_timestamp_seconds`: a stalled engine delays every pipeline; see `CelloEngineTickStalled`.
3. `increase(cello_schedule_ticks_skipped_total[1h])` for the pipeline: ticks consumed while the previous run was still running under `concurrencyPolicy: Forbid`.
4. `kubectl get pipeline -n <pipeline-namespace> <pipeline>`: is it suspended or not accepted?
5. `GET /v1/runs`: is a run of the pipeline still running?

## Remediation

- A stalled engine: follow `CelloEngineTickStalled`.
- A run that never ends: follow `CelloRunStuck`.
- Tune with `alerts.thresholds.CelloScheduleOverdue`, or per pipeline with an `alerts.pipelines` entry (`thresholds`, `disabled`).
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloScheduleOverdue`.

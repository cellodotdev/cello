# CelloRunSuccessSlowBurn

Severity: warning. Group: `cello.slo`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md). Objective: [docs/slo.md](../slo.md).

## Meaning

The error budget of the run success objective (runs of a pipeline finish without failing; target `alerts.slo.targets.runSuccess`) is burning slow: the error ratio of the last 6 hours (`cello:slo_run_success:error_ratio_rate6h`) and of the last 30m (`cello:slo_run_success:error_ratio_rate30m`) are both more than 2 times the budget, `1 - target` (`alerts.thresholds.CelloRunSuccessSlowBurn`; `for: 15m`). A burn rate of 2 spends 0.28% of the 30 day error budget per hour: the whole budget in about 15 days. Both windows must agree, so the alert fires early and resolves as soon as the burn stops. The records are in the group `cello.slo.records`; `cello:slo_run_success:error_budget_remaining` shows what is left of the 30 day budget.

## Impact

The pipeline's results are unreliable: failed runs deliver nothing downstream. The objective is per pipeline, so one failing pipeline pages without hiding the others.

## Diagnosis

1. `sum by (namespace, pipeline) (increase(cello_runs_finished_total{state="failed"}[6h])) / sum by (namespace, pipeline) (increase(cello_runs_finished_total{state=~"succeeded|failed"}[6h]))`: how many runs of the pipeline fail?
2. `GET /v1/runs?namespace=<ns>&pipeline=<name>&state=failed` for the failed runs and their `error`; `GET /v1/runs/{runId}/events` for the `task_failed` events.
3. `sum by (task_name) (increase(cello_tasks_completed_total{status="failed"}[6h]))` (`CelloTaskFailures`) to find the stage that fails.
4. The worker logs of that stage, filtered by `run_id`; a dependency that is down shows up as the same error in every run.

## Remediation

- A bug or bad input in a worker: fix it and retry the runs with `POST /v1/runs/{runId}/retry`.
- A dependency that is down: restore it and retry the failed runs.
- Runs that fail because workers were lost (`CelloWorkerExpirations`) or the database was down: see those runbooks.
- Opt a pipeline out or retune it with an `alerts.pipelines` entry (`thresholds`, `disabled`); change the objective for every pipeline with `alerts.slo.targets.runSuccess` (`docs/slo.md`).
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloRunSuccessSlowBurn`; to change how fast a burn must be before it fires, set `alerts.thresholds.CelloRunSuccessSlowBurn`.

# CelloScheduleDelayFastBurn

Severity: critical. Group: `cello.slo`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md). Objective: [docs/slo.md](../slo.md).

## Meaning

The error budget of the schedule delay objective (scheduled runs start within 60 s of their schedule tick; target `alerts.slo.targets.scheduleDelay`) is burning fast: the error ratio of the last 1 hour (`cello:slo_schedule_delay:error_ratio_rate1h`) and of the last 5m (`cello:slo_schedule_delay:error_ratio_rate5m`) are both more than 6 times the budget, `1 - target` (`alerts.thresholds.CelloScheduleDelayFastBurn`; `for: 2m`). A burn rate of 6 spends 0.83% of the 30 day error budget per hour: the whole budget in about 5 days. Both windows must agree, so the alert fires early and resolves as soon as the burn stops. The records are in the group `cello.slo.records`; `cello:slo_schedule_delay:error_budget_remaining` shows what is left of the 30 day budget.

## Impact

Scheduled runs are late: the pipeline's data is stale by about the delay, and every later stage starts late too.

## Diagnosis

1. `histogram_quantile(0.99, sum by (le, pipeline) (rate(cello_schedule_delay_seconds_bucket[1h])))` by pipeline: one pipeline or all of them?
2. `cello_engine_tick_duration_seconds` (for example `histogram_quantile(0.99, sum by (le) (rate(cello_engine_tick_duration_seconds_bucket[1h])))`) and `cello_engine_last_tick_timestamp_seconds`: a pass that takes seconds delays every due schedule behind it; the load test of `docs/performance.md` shows the pass in which 100 pipelines come due taking about 7 s.
3. `CelloEngineTickStalled`, `CelloNoLeader` and `CelloEngineErrors`: an engine that does not tick, a missing leader or a database that fails the pass.
4. `cello_db_connections_in_use` against `cello_db_connections_max_open` (`CelloDatabasePoolSaturated`): a saturated pool slows each step of the pass.

## Remediation

- A slow pass because many runs come due or change stage at once: spread the schedules (`*/5` instead of every pipeline on the minute), raise `DB_MAX_OPEN_CONNS` (`database.pool.maxOpenConns`) if the pool is saturated, and give Postgres more I/O.
- No engine or no leader: follow `CelloEngineTickStalled` or `CelloNoLeader`.
- A database outage ends with a burst of late runs (the engine starts one run per overdue pipeline once it is back): the budget burn stops by itself; check `CelloOrchestratorNotReady` and the database.
- Retune the target with `alerts.slo.targets.scheduleDelay` only when the objective itself is wrong for your pipelines (`docs/slo.md`).
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloScheduleDelayFastBurn`; to change how fast a burn must be before it fires, set `alerts.thresholds.CelloScheduleDelayFastBurn`.

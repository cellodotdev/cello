# CelloEngineTickStalled

Severity: critical. Group: `cello.engine`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

The run engine last finished a pass more than 30 s ago (`alerts.thresholds.CelloEngineTickStalled`; `for: 5m`). The engine ticks every `ENGINE_INTERVAL` on the leader. A replica that is not the leader exports 0, so the alert uses the freshest tick across pods; the age is measured at scrape time, so the gap between a scrape and the rule evaluation does not count.

## Impact

No scheduled run starts and no running run advances to its next stage. Tasks already assigned to workers still finish, but their results do not move the run on.

## Diagnosis

1. Run `min(timestamp(cello_engine_last_tick_timestamp_seconds{namespace="<namespace>"}) - cello_engine_last_tick_timestamp_seconds{namespace="<namespace>"})`.
2. `cello_engine_tick_duration_seconds` (for example `histogram_quantile(0.99, sum by (le) (rate(cello_engine_tick_duration_seconds_bucket[5m])))`): a pass that takes minutes keeps the next one from starting.
3. `kubectl -n <namespace> logs deploy/<release>` for error lines around the last tick.
4. `cello_db_connections_in_use` against `cello_db_connections_max_open`: a saturated pool stalls the pass.
5. With `PPROF_ENABLED=true`, `GET /debug/pprof/goroutine?debug=2` on the metrics port shows where the engine is blocked.

## Remediation

- A saturated or unreachable database: see `CelloDatabasePoolSaturated` and `CelloOrchestratorNotReady`.
- A pass that is slow because of the work in it: raise `DB_MAX_OPEN_CONNS` or reduce the number of running runs.
- A hung process with no cause in the logs: restart the pod and keep the goroutine dump for an issue.
- A threshold that is too tight for a long `ENGINE_INTERVAL`: raise `alerts.thresholds.CelloEngineTickStalled`.
- `DB_MAX_OPEN_CONNS` is the chart value `database.pool.maxOpenConns`. Settings such as `WORKER_TIMEOUT`, `ENGINE_INTERVAL`, `METRICS_REFRESH_INTERVAL` and `PPROF_ENABLED` are environment variables of the orchestrator that the chart does not expose as values; see the chart section of `docs/ENGINEERING.md`.
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloEngineTickStalled`.

# CelloQueueStatsStale

Severity: warning. Group: `cello.engine`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

A snapshot collector (`collector` label: `runs` or `queue`) has not refreshed its gauges for more than 600 s (`alerts.thresholds.CelloQueueStatsStale`; `for: 5m`). Refreshes run on the leader every `METRICS_REFRESH_INTERVAL`.

## Impact

Alerts and dashboards that read snapshot gauges (`cello_tasks`, `cello_queue_oldest_queued_age_seconds`, `cello_runs_running`, the schedule gauges) see old values, so queue and schedule alerts can miss a problem or keep firing.

## Diagnosis

1. Run `time() - max by (collector) (cello_collector_last_success_timestamp_seconds{namespace="<namespace>"})`.
2. `increase(cello_collector_failures_total[1h])` by `collector` shows whether refreshes fail.
3. `kubectl -n <namespace> logs deploy/<release>` for the line `metrics refresh failed` with `collector` and `error`.
4. Check the database: `cello_db_connections_in_use` and `/readyz`.
5. `cello_engine_last_tick_timestamp_seconds`: if the engine is stalled too, this replica may not be the leader.

## Remediation

- A database error in the log: fix the database or its connectivity; the collector recovers at the next refresh.
- No leader: check that one pod is ready (`CelloOrchestratorUnavailable`); snapshot gauges exist only on the leader.
- A `METRICS_REFRESH_INTERVAL` close to the threshold: raise `alerts.thresholds.CelloQueueStatsStale`.
- `DB_MAX_OPEN_CONNS` is the chart value `database.pool.maxOpenConns`. Settings such as `WORKER_TIMEOUT`, `ENGINE_INTERVAL`, `METRICS_REFRESH_INTERVAL` and `PPROF_ENABLED` are environment variables of the orchestrator that the chart does not expose as values; see the chart section of `docs/ENGINEERING.md`.
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloQueueStatsStale`.

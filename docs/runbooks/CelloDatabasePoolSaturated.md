# CelloDatabasePoolSaturated

Severity: warning. Group: `cello.database`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

More than 90% of an orchestrator pod's database connections have been in use for 10 minutes (`alerts.thresholds.CelloDatabasePoolSaturated`; `for: 10m`).

## Impact

Requests and the engine wait for a free connection: the API slows down, the engine falls behind and readiness may fail.

## Diagnosis

1. Run `max by (pod) (cello_db_connections_in_use{namespace="<namespace>"} / cello_db_connections_max_open{namespace="<namespace>"})`.
2. `cello_db_connections_open`, `cello_db_connections_idle`, `rate(cello_db_connections_wait_count_total[5m])` and `rate(cello_db_connections_wait_duration_seconds_total[5m])`: do requests wait?
3. `cello_http_request_duration_seconds` with `route!="/v1/workers/{workerId}/poll"`: slow requests hold connections (held polls are excluded because they last up to `POLL_TIMEOUT`).
4. In Postgres, `SELECT state, count(*) FROM pg_stat_activity GROUP BY state` shows who holds connections.

## Remediation

- Raise `DB_MAX_OPEN_CONNS` (`database.pool.maxOpenConns`) if Postgres has room (`max_connections`).
- Fix slow queries or a stuck transaction found in `pg_stat_activity`.
- Tune with `alerts.thresholds.CelloDatabasePoolSaturated`.
- `DB_MAX_OPEN_CONNS` is the chart value `database.pool.maxOpenConns`. Settings such as `WORKER_TIMEOUT`, `ENGINE_INTERVAL`, `METRICS_REFRESH_INTERVAL` and `PPROF_ENABLED` are environment variables of the orchestrator that the chart does not expose as values; see the chart section of `docs/ENGINEERING.md`.
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloDatabasePoolSaturated`.

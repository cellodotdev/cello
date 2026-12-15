# CelloDatabaseListenReconnects

Severity: warning. Group: `cello.database`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

A LISTEN connection (`channel` label: `cello_tasks` or `cello_runs`) was lost more than 3 times in 15 minutes (`alerts.thresholds.CelloDatabaseListenReconnects`; `for: 5m`).

## Impact

Wake-ups fall back to polling: workers learn about new tasks and the engine about finished tasks later, by up to the poll or tick interval.

## Diagnosis

1. Run `sum by (channel) (increase(cello_db_listen_reconnects_total{namespace="<namespace>"}[15m]))`.
2. `kubectl -n <namespace> logs deploy/<release>` around the reconnects for the listener's error.
3. Postgres restarts or failovers in the same window.
4. Connection poolers or proxies between the orchestrator and Postgres that drop idle or LISTEN connections (a pooler in transaction mode cannot serve LISTEN).

## Remediation

- Point `DATABASE_URL` at Postgres directly, or at a pooler in session mode.
- Raise the idle timeout of the proxy in the path.
- Fix Postgres restarts.
- Tune with `alerts.thresholds.CelloDatabaseListenReconnects`.
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloDatabaseListenReconnects`.

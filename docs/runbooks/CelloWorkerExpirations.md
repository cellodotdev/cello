# CelloWorkerExpirations

Severity: warning. Group: `cello.workers`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

More than 3 workers of a task name went silent and were removed in 10 minutes (`alerts.thresholds.CelloWorkerExpirations`; `for: 5m`). A worker expires after `WORKER_TIMEOUT` without a heartbeat.

## Impact

Their assigned tasks are taken back and retried, which delays runs and uses attempts.

## Diagnosis

1. Run `sum by (task_name) (increase(cello_worker_expirations_total{namespace="<namespace>"}[10m]))`.
2. `increase(cello_tasks_released_total{reason="expired"}[10m])` for the task name: tasks given back.
3. Worker pod restarts and out-of-memory kills: `kubectl get pods` and `kubectl describe pod`.
4. The network between the workers and the orchestrator, and the orchestrator's responsiveness (`CelloHttp5xxRate`, `CelloEngineTickStalled`).
5. `WORKER_TIMEOUT` against the workers' heartbeat interval (`WORKER_HEARTBEAT_INTERVAL`, 10 s by default): a handler that blocks the heartbeat expires its worker.

## Remediation

- Crashing workers: fix the crash or raise their memory.
- Blocked heartbeats: keep the heartbeat independent of the handler, or raise `WORKER_TIMEOUT`.
- Tune with `alerts.thresholds.CelloWorkerExpirations`, or per pipeline with an `alerts.pipelines` entry (`taskNames` and `thresholds`).
- `DB_MAX_OPEN_CONNS` is the chart value `database.pool.maxOpenConns`. Settings such as `WORKER_TIMEOUT`, `ENGINE_INTERVAL`, `METRICS_REFRESH_INTERVAL` and `PPROF_ENABLED` are environment variables of the orchestrator that the chart does not expose as values; see the chart section of `docs/ENGINEERING.md`.
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloWorkerExpirations`.

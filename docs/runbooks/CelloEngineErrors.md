# CelloEngineErrors

Severity: warning. Group: `cello.engine`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

The run engine logged errors in each of the last 10 minutes: the increase of `cello_engine_tick_errors_total` over 5 minutes is above 0 (`alerts.thresholds.CelloEngineErrors`; `for: 10m`). The engine leaves a failed step for the next pass to repeat.

## Impact

The affected runs do not start or advance until the error stops; unaffected runs continue.

## Diagnosis

1. Run `sum(increase(cello_engine_tick_errors_total{namespace="<namespace>"}[5m]))`.
2. `kubectl -n <namespace> logs deploy/<release>` and look for error-level lines. Lines about a run carry `run_id`.
3. `GET /v1/runs/{runId}` for the run named in the log: its `state` and `error`.
4. `GET /v1/runs/{runId}/events` for the last events of that run.
5. If the errors name the database, check `cello_db_connections_in_use` and Postgres.

## Remediation

- A database error: fix the database or its connectivity; the engine repeats the step.
- An error tied to one run: cancel it with `POST /v1/runs/{runId}/cancel` if it cannot progress, and open an issue with the log lines.
- Tolerate rare errors by raising `alerts.thresholds.CelloEngineErrors`.
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloEngineErrors`.

# CelloHttp5xxRate

Severity: critical. Group: `cello.engine`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

More than 5% of the orchestrator's API requests returned a 5xx status over 10 minutes (`alerts.thresholds.CelloHttp5xxRate`; `for: 5m`), with more than 0.05 requests per second so that a quiet API does not alert.

## Impact

API callers, workers and the dashboard see failures. Workers retry their calls, so tasks may be delayed or released.

## Diagnosis

1. Run `sum(rate(cello_http_requests_total{namespace="<namespace>",route!~"/healthz|/readyz",code=~"5.."}[10m])) / sum(rate(cello_http_requests_total{namespace="<namespace>",route!~"/healthz|/readyz"}[10m]))`. The probe routes are left out: a failing `/readyz` is `CelloOrchestratorNotReady`.
2. `sum by (route, code) (rate(cello_http_requests_total[5m]))` names the failing routes.
3. `kubectl -n <namespace> logs deploy/<release>`: lines `http request` with `status` of 500 or more carry `path` and `request_id`; the same `request_id` finds the error logged by the handler.
4. `cello_db_connections_in_use` and `/readyz`: most 5xx responses come from the database.

## Remediation

- A database problem: see `CelloOrchestratorNotReady` and `CelloDatabasePoolSaturated`.
- One route failing: open an issue with the `request_id` log lines.
- Raise `alerts.thresholds.CelloHttp5xxRate` only after the cause is known.
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloHttp5xxRate`.

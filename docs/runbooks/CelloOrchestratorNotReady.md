# CelloOrchestratorNotReady

Severity: warning. Group: `cello.availability`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

A pod of the orchestrator (`pod` label) has failed its readiness check for 5 minutes (`kube_pod_status_ready{condition="true"}` is 0; `for: 5m`). The alert has no threshold.

## Impact

Kubernetes removes the pod from the Service: with one replica the API and the worker protocol are unreachable. A database outage shows up here, because `/readyz` pings Postgres.

## Diagnosis

1. Run `kube_pod_status_ready{namespace="<namespace>",condition="true"}`.
2. Port-forward (`kubectl -n <namespace> port-forward deploy/<release> 8080:8080 8082:8082`) and `GET http://localhost:8080/readyz`: the body names the failing check, `database`, `task_listener` or `schema`.
3. The pod log has the line `readiness check failed` with `check` and `error`.
   A `database unreachable; retrying` line means the pod started while Postgres was unreachable and is waiting up to `DB_STARTUP_TIMEOUT`.
4. `cello_db_connections_in_use`, `cello_db_connections_max_open` and `cello_db_listen_reconnects_total` show a saturated pool or a dropping LISTEN connection.
5. For `schema`: `orchestrator migrate status` against the database; the schema is older than the migrations embedded in the binary.

## Remediation

- `database`: check that Postgres is up and reachable from the pod and that the credentials in the Secret are valid.
- `task_listener`: the `cello_tasks` LISTEN connection is down; check Postgres and any pooler between them, which must keep LISTEN connections (session mode).
- `schema`: run `orchestrator migrate up` against the database; see the Install steps in `docs/ENGINEERING.md`.
- Without a cause in the checks, restart the pod and watch `/readyz`; if it fails again, collect the logs and open an issue.
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloOrchestratorNotReady`.

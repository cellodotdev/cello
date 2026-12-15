# 0017. Audit records

- Status: Accepted
- Date: 2026-12-08

## Context

With authenticated callers ([ADR-0014](0014-authentication-and-authorization.md)) the orchestrator knows who starts and cancels runs, but keeps no record of it. An operator who asks who retried a run, or who registered a worker, can only search request logs, which carry no principal and rotate away.

## Decision

- **Table.** `audit_records` holds one row per audited call: `at`, `principal` (the Kubernetes username), `method`, `route` (the ServeMux pattern's path, so the route set is bounded), `status`, optional `namespace`, `pipeline`, `run_id` and `worker_id`, and `source_address` (the host of the connection's remote address; behind a proxy that is the proxy). Indexes on `(namespace, id)` and `at` serve the listing and the pruning.
- **Append-only.** A trigger refuses every `UPDATE` (`audit_records is append-only`). `DELETE` stays allowed for retention. The trigger guards against bugs and casual edits; a role that owns the table can still drop it, so the runtime role should not be the owner (`docs/postgres-roles.sql`).
- **What is audited.** Starting a run, cancelling and retrying a run, `POST /v1/tasks`, and registering, draining and deregistering a worker. Heartbeat, poll, result, input and output are not audited: they are the worker's steady traffic, bound to its session, and would bury the records that matter. Reads are not audited.
- **Who is recorded.** Only callers that authenticated. A request without a valid token gets 401 before any route runs and leaves no record: the table cannot be filled by anyone without a token. A call that an authenticated caller makes and the orchestrator rejects (403, 404, 409, 429) is recorded with its status.
- **Namespace.** The record names the namespace of the pipeline or run the call addressed, taken from the path or, for runs addressed by id, from the run, whether or not the caller may act in it. A worker's registration names its scope; a call on a worker's session names the session's scope. Bare tasks and unscoped workers have none.
- **Best effort.** The record is appended after the response is written, with a 5 s timeout and without the request's cancellation. When the append fails the failure is logged (`append audit record failed`) and the call stands. A call is never refused because the audit table is down, at the price of a gap in the records.
- **Reading.** `GET /v1/audit` lists records newest first with `namespace`, `limit` (1 to 200) and an opaque `cursor`. A ServiceAccount sees the records of its own namespace; a cluster-wide caller sees every record, those without a namespace included. A namespace outside the grant gives an empty list, as for the other lists.
- **Retention.** Records are deleted after `RUN_RETENTION`, in batches of `PRUNE_BATCH_SIZE` every `PRUNE_INTERVAL`, by a pruner that runs on the leader replica (the delete is idempotent, so a failover loses nothing). `RUN_RETENTION=0` keeps them.

## Consequences

- Every mutating route wraps its handler with `auditx.Recorder.Wrap`; a new mutating route must do the same and, where the namespace is not in the path, call `auditx.Annotate`.
- The records are as trustworthy as the Postgres role boundary; shipping them to an external log is left to the operator (the same data is easy to export with the API).

# 0016. Payload exposure

- Status: Accepted
- Date: 2026-12-08

## Context

Task inputs and outputs and run inputs are customer data: they can carry personal data, credentials and documents. [ADR-0014](0014-authentication-and-authorization.md) limits who may call the API by namespace, but a namespace grant says nothing about reading the data that flows through the tasks, and nothing yet kept payloads out of logs, metrics and traces. Worker error messages are the leak most easily missed: a worker that fails to parse an input often puts the input into the message.

## Decision

- **Separate payload grant.** `GET /v1/tasks/{taskId}` and the `POST /v1/tasks` response include `input`, `inputRef`, `output` and `outputRef` only for ServiceAccounts listed in `AUTH_PAYLOAD_PRINCIPALS` (comma-separated `namespace/name`, chart value `auth.payloadPrincipals`). Other callers that may see the task (its namespace, or cluster-wide) get it without those fields, with status 200. The grant is separate from namespace access so that a team that may start and watch runs does not thereby read what they process.
- **Run input is never returned.** No route returns the input a run was started with. The tasks of a run are listed without payloads.
- **Worker error text is not a payload, and it is bounded.** `error.message` of a `failed` or `retry` result is cut to 4096 bytes at a character boundary. It is stored with the task and the run, and every reader of the namespace sees it through `GET /v1/runs/{runId}` and `GET /v1/runs/{runId}/tasks`. It is never written to logs, metric labels or span attributes: logs and spans say that a task failed and in which stage, the API carries the text.
- **Worker authors must not echo payloads into errors.** The worker protocol states it. The orchestrator cannot detect it.
- **No payload in telemetry.** No log attribute, metric label or span attribute may carry task input, task output, run input or worker error text. `TestPayloadsStayOutOfLogsAndMetrics` (`internal/app`) runs a pipeline with a sentinel in the run input and the worker's error and fails when the sentinel appears in the logs or in a metric label.

## Consequences

- Dashboards, `curl` sessions and test clients that read task payloads need a ServiceAccount in `AUTH_PAYLOAD_PRINCIPALS`: the dev `developer` account and the conformance account have it.
- A failed run's log line reads `stage <name>: a task failed`; the worker's own text is in the API only.
- At rest the data is as protected as the Postgres volume and the object storage bucket: the platform must encrypt them (cloud disk encryption, KMS). Cello does not encrypt columns. Payloads are deleted with the run that owns them under `RUN_RETENTION` ([ADR-0006](0006-run-retention.md)).

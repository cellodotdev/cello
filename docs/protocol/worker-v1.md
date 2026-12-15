# Cello worker protocol v1

Normative spec. Machine-readable form: [`worker-v1.openapi.yaml`](worker-v1.openapi.yaml). Rationale: [ADR-0002](../adr/0002-worker-protocol.md).

A worker defines a handler per task name. On startup it tells the controller (the orchestrator) it is ready and which tasks it handles. The controller tracks which workers are available and assigns each task to an available worker. The protocol is HTTP/1.1 + JSON; workers only make outbound calls and learn about work by long-polling.

## Terms

- **task name**: string identifying a kind of work, e.g. `extract`. Grammar `^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`, max 63 characters (same as `Stage.Name`).
- **task**: one unit of work: `id`, `name` (a task name), `input` (any JSON), later `output` or `error`.
- **worker**: one registration (session) of a worker process. A restarted process registers again and gets a new id.
- **handler**: the worker-side function bound to a task name.

## Conventions

- Base URL: the orchestrator HTTP server (in-cluster `http://orchestrator.cello.svc:8080`). Workers read it from the environment variable `CELLO_ORCHESTRATOR_URL`.
- Bodies are `application/json`. Receivers ignore unknown fields. Request bodies are capped at `MAX_BODY_BYTES` (default 1 MiB, `1 << 20` bytes); larger payloads are passed by reference (claim-check, ADR-0001). The cap and the three timings the register response reports (`heartbeatIntervalSeconds` 10, `workerTimeoutSeconds` 30, `pollTimeoutSeconds` 20 by default) are orchestrator settings (`MAX_BODY_BYTES`, `WORKER_HEARTBEAT_INTERVAL`, `WORKER_TIMEOUT`, `POLL_TIMEOUT`; see `docs/ENGINEERING.md`); workers use the values the response reports.
- Ids are lowercase UUID strings.
- Error body, every non-2xx response: `{"code":"<code>","error":"<human text>"}`. Codes: `invalid_request` (400), `unauthenticated` (401), `forbidden` (403), `worker_not_found` (404), `task_not_found` (404), `task_not_assigned` (409), `payload_not_found` (404), `payload_too_large` (413), `internal` (500, text `internal error`), `unavailable` (503, any endpoint: the orchestrator cannot reach its database; `Retry-After: 5`), `shutting_down` (503, poll only; `Retry-After: 1`).
- Every request carries `Authorization: Bearer <token>`; see Authentication.
- Delivery is at-least-once: a task can run more than once; handlers must be idempotent. `attempt` (1-based) counts counted deliveries: every assignment of the task increments it.

## Authentication

Every request carries `Authorization: Bearer <token>`. The token is a Kubernetes ServiceAccount token whose audience includes the orchestrator's `AUTH_AUDIENCE` (default `cello`); the orchestrator validates it with TokenReview. The default pod token, whose audience is the API server, is refused. ADR-0014 has the rationale.

- `401 unauthenticated` (with `WWW-Authenticate: Bearer`): the token is missing, malformed, invalid, expired or has the wrong audience. A worker must treat it as fatal for the session, like `worker_not_found`: the credential must be fixed or refreshed before it registers again.
- `403 forbidden`: the credential is valid but not permitted: it is not a ServiceAccount token, the worker id in the path belongs to a session registered with another credential, a registration names a namespace (`scope.namespace`) other than the ServiceAccount's own, or a registration without `scope` and `POST /v1/tasks` come from a ServiceAccount that is not cluster-wide (`AUTH_CLUSTER_PRINCIPALS`; ADR-0014).
- A session is bound to the credential that registered it. Registration records the credential's subject: `pod:<pod uid>` for a token bound to a pod, otherwise `serviceaccount:<namespace>/<name>`. Every later call on `/v1/workers/{workerId}...` (heartbeat, poll, result, input, output, drain, deregister) must present the same subject. A worker id that is unknown, or not a UUID, gets the answers it always did.
- Rotation is a refresh, not a new registration. The kubelet rewrites a projected token before it expires and a worker reads the file again for every request; the new token has the same pod uid, so the session continues. Any token of the same ServiceAccount continues a session that was registered with a token that is not bound to a pod.
- A credential with another subject gets `403 forbidden`. The worker restarts and registers a new session; the old one expires after `WORKER_TIMEOUT` and its tasks are released.
- Pods that the orchestrator runs for a stage get the token mounted at `/var/run/secrets/cello.dev/serviceaccount/token` (a projected volume with audience `AUTH_AUDIENCE`, valid for 1 hour) and `CELLO_TOKEN_FILE` set to that path; they need no setup.
- A worker reads its token from the file named by `CELLO_TOKEN_FILE` (read again for every request, so that rotation needs no restart), else from `CELLO_TOKEN`. The SDKs from version 0.2.0 on send it.

## Versions and compatibility

The protocol has two versions, negotiated at registration.

- **1.0**: the first published protocol: register, heartbeat answering `204`, poll, result with status `succeeded` or `failed`, deregister.
- **1.1**: everything this document describes: the 1.0 protocol plus the features below and the negotiation itself.

Negotiation:

- The register request may carry `protocolVersions`, an array of version strings the worker speaks. The orchestrator selects the highest supported version the array lists and ignores entries it does not know.
- Without `protocolVersions` (absent or `null`) the worker is a 1.0 worker. A `protocolVersions` that lists no supported version, `[]` included, is rejected with 400 `invalid_request`.
- The register response reports the selected `protocolVersion` and `features`, the names of what this orchestrator serves at that version: `[]` for 1.0, the nine names below for 1.1. The version is stored on the worker session and listed by `GET /v1/workers` as `protocolVersion`.
- A register response without `protocolVersion` comes from an orchestrator that predates negotiation: treat it as version 1.0 with no features.
- Features are advertised, not gated: a 1.0 session still gets every response field and may call every route, so workers written before negotiation behave as before. `features` tells a client what the orchestrator serves.

| Feature | Meaning |
| --- | --- |
| `stop-list` | the heartbeat answers `200` with `stopTaskIds` |
| `deadline` | assignments carry `deadline` when the stage has a timeout |
| `result-retry` | `retryable` on `failed` results and the `retry` status with `retryAfterSeconds` and `countAttempt` |
| `stage-pause` | `pauseStage` on `retry` results |
| `task-metadata` | `maxAttempts`, `priority` and the origin fields on tasks |
| `drain` | `POST /v1/workers/{workerId}/drain` |
| `payload-ref` | `inputRef` and `outputRef`, the input and output routes and `maxInlineBytes` and `maxPayloadBytes`; usable only when `maxPayloadBytes` is above 0 |
| `trace-context` | `traceparent` and `tracestate` on assignments |
| `queue-scope` | `scope` on the register request and on the Worker object; see "Queue scope" |

Compatibility rules:

- Changes within v1.x are additive: new optional request fields, new response fields, new routes, new feature names. Receivers ignore unknown fields and unknown feature names.
- Removing or renaming a field, changing a type or a meaning, or making an optional field required is breaking. It requires a new major version with a new path prefix (`/v2`) and a new spec file.

Authentication is a breaking change made within v1, before the first production deployment (ADR-0014). A worker without a valid credential is refused with 401 at every protocol version.

## Endpoints

| Method + path | Request body | Success | Errors |
| --- | --- | --- | --- |
| `POST /v1/workers` | `{"name":"<pod name>","tasks":["extract"],"capacity":2,"lifecycle":"long-running","scope":{"namespace":"shop","pipeline":"orders"},"protocolVersions":["1.0","1.1"]}` | `201` `{"workerId":"<uuid>","heartbeatIntervalSeconds":10,"workerTimeoutSeconds":30,"pollTimeoutSeconds":20,"maxInlineBytes":1048576,"maxPayloadBytes":16777216,"protocolVersion":"1.1","features":["stop-list","deadline","result-retry","stage-pause","task-metadata","drain","payload-ref","trace-context","queue-scope"]}` | 400, 413, 401 `unauthenticated`, 403 `forbidden` (foreign or missing `scope` without a cluster-wide grant) |
| `POST /v1/workers/{workerId}/heartbeat` | `{"activeTaskIds":["<uuid>"]}` | `200` `{"stopTaskIds":["<uuid>"]}` (always present, `[]` when none) | 400, 404 `worker_not_found`, 401 `unauthenticated`, 403 `forbidden` |
| `POST /v1/workers/{workerId}/poll` | none (body ignored) | `200` `{"tasks":[AssignedTask]}`, see below; `{"tasks":[]}` after the hold expires | 404 `worker_not_found`, 401 `unauthenticated`, 403 `forbidden`, 503 `shutting_down` (this replica is shutting down; `Retry-After: 1`) |
| `POST /v1/workers/{workerId}/tasks/{taskId}/result` | `{"status":"succeeded","output":<any JSON>}`, `{"status":"succeeded","outputRef":"tasks/<taskId>/output"}`, `{"status":"failed","error":{"message":"..."},"retryable":false}` or `{"status":"retry","retryAfterSeconds":30,"countAttempt":false,"pauseStage":true,"error":{"message":"..."}}` | `204` | 400, 409 `task_not_assigned`, 413, 401 `unauthenticated`, 403 `forbidden` |
| `POST /v1/workers/{workerId}/drain` | none | `204` | 404 `worker_not_found`, 401 `unauthenticated`, 403 `forbidden` |
| `GET /v1/workers/{workerId}/tasks/{taskId}/input` | none | `200` the input, raw JSON (`Content-Type: application/json`, `Content-Length`) | 404 `payload_not_found`, 409 `task_not_assigned`, 401 `unauthenticated`, 403 `forbidden` |
| `PUT /v1/workers/{workerId}/tasks/{taskId}/output` | the output, raw JSON; `Content-Length` required | `201` `{"outputRef":"tasks/<taskId>/output"}` | 400, 409 `task_not_assigned`, 413 `payload_too_large`, 401 `unauthenticated`, 403 `forbidden` |
| `DELETE /v1/workers/{workerId}` | none | `204` (also when the worker is unknown) | 401 `unauthenticated`, 403 `forbidden` |
| `GET /v1/workers` | optional query filters `taskName`, `lifecycle` (`long-running` or `single-task`), `available` (`true` or `false`) and `namespace`, combined with AND. A caller that is not cluster-wide gets the workers scoped to its namespace only; `namespace` outside its grant gives `[]`, not 403 | `200` `{"workers":[Worker]}` ordered by registration time | 400 `invalid_request`, 500, 401 `unauthenticated`, 403 `forbidden` |
| `POST /v1/tasks` | `{"name":"extract","input":<any JSON>}` | `201` Task | 400, 413, 404 `not_found` unless `DEV_BARE_TASKS` is set, 401 `unauthenticated`, 403 `forbidden` (the caller is not cluster-wide) |
| `GET /v1/tasks/{taskId}` | none | `200` Task | 404 `task_not_found` (also for a task of another namespace, and for a bare task unless the caller is cluster-wide), 401 `unauthenticated`, 403 `forbidden` |

Worker object: `{"id","name","tasks":[...],"capacity":2,"activeTasks":0,"available":true,"lifecycle":"long-running","draining":false,"scope":{"namespace":"shop","pipeline":"orders"},"protocolVersion":"1.1","registeredAt":"<RFC 3339>","lastSeenAt":"<RFC 3339>"}`. `available` is `!draining && activeTasks < capacity`. `scope` is present only for a worker registered with one.

AssignedTask object (poll): `{"id","name","input","attempt","maxAttempts","priority"}` always, plus `deadline` when the stage has a timeout, `traceparent` (and `tracestate` when the run carries one) for tasks of a run that has a trace, and the origin fields below. `traceparent` is the W3C trace context of this delivery: its trace id is the run's trace and its span id belongs to this delivery; it differs on every delivery of the task.

Task object: `{"id","name","state","attempt","maxAttempts","priority","createdAt"}` always, plus `output`, `error` (`{"message":"..."}`), `workerId`, `assignedAt`, `finishedAt`, `deadline` and the origin fields only when set. `input`, `inputRef`, `output` and `outputRef` are the task's payloads and appear only for callers listed in the orchestrator's `AUTH_PAYLOAD_PRINCIPALS` (a payload reader gets `"input":null` for a null input); other callers that may see the task get it without them (ADR-0016). `maxAttempts` is the stage's `retry.maxAttempts`, 1 for tasks queued through `POST /v1/tasks` and for stages without `retry`.

Payload fields (on both objects, only when the payload was passed by reference): `inputRef` (the object key of the input; `input` is then `null`) and, on the Task object, `outputRef` (`output` is then `null`). See "Payloads by reference".

Origin fields (on both objects, only for tasks of a pipeline run; indexes start at 0 and 0 is emitted): `runId`, `namespace` and `pipeline` (of the run's pipeline), `stage` (the stage name, equal to `name`), `stageIndex`, `batchIndex` (position among the tasks of the stage) and `batchCount` (number of tasks of the stage). Receivers ignore fields they do not know.

`state` is `queued | assigned | succeeded | failed | cancelled`.

## Field rules

Violations return 400 `invalid_request`.

- Register: `name` required, 1..253 characters. `tasks` required, 1..64 unique task names. `capacity` optional integer 1..1024, default 1. `lifecycle` optional, `long-running` (default) or `single-task`; `single-task` with a `capacity` other than 1 is rejected. `scope` optional object `{namespace, pipeline}`; absent or `null` means unscoped; both fields are required (400 text `scope needs namespace and pipeline`), `namespace` must be a DNS-1123 label (`scope.namespace must be a DNS-1123 label`) and `pipeline` a DNS-1123 subdomain (`scope.pipeline must be a DNS-1123 subdomain`). `protocolVersions` optional array of strings; absent or `null` means 1.0; an array that lists no supported version (`[]` included) is rejected (400 text `protocolVersions offers no supported version (supported: 1.0, 1.1)`).
- Result `outputRef` must equal `tasks/<taskId>/output` (400 text `outputRef does not belong to this task`) and excludes `output` (400 text `output and outputRef are mutually exclusive`).
- Heartbeat: `activeTaskIds` required (may be `[]`), every entry a UUID.
- Result: `status` required, `succeeded`, `failed` or `retry` (400 text `status must be succeeded, failed or retry`). `failed` requires a non-empty `error.message`; every `error.message` is cut to its first 4096 bytes at a character boundary; its optional boolean `retryable` defaults to `true`. `retry` takes an optional integer `retryAfterSeconds` 0 to 86400 (400 text `retryAfterSeconds must be between 0 and 86400`), an optional boolean `countAttempt` (default `true`), an optional boolean `pauseStage` (default `false`) and an optional `error.message` (default `retry requested`). `succeeded` with `output` absent stores JSON `null`.
- Enqueue: `name` required, a valid task name. `input` absent stores JSON `null`. The controller does not check that a worker handles the name; the task waits.
- Path ids that are not UUIDs behave as unknown ids: heartbeat and poll return 404 `worker_not_found`, result returns 409 `task_not_assigned`, `GET /v1/tasks/{taskId}` returns 404 `task_not_found`, `DELETE` returns 204.

## Semantics

- **Availability.** A worker is known while its registration exists. It stays alive by heartbeating every `heartbeatIntervalSeconds`; every poll also counts. A worker silent for `workerTimeoutSeconds` is removed and its `assigned` tasks are released.
- **Assignment.** On each poll the controller assigns queued tasks whose name the worker registered, highest `priority` first (an integer from -100 to 100, 0 unless the run was started with a priority) and, among equal priorities, oldest first, up to `capacity` minus the worker's `assigned` tasks and up to the `maxParallel` limit of each task's stage (a task of a limited stage whose queue already has `maxParallel` assigned tasks waits; it becomes claimable when one of them leaves `assigned`). If none are assignable the poll is held up to `pollTimeoutSeconds`, then returns `{"tasks":[]}`. Worker HTTP clients use a poll timeout of `pollTimeoutSeconds + 10` seconds.
- **Queue scope.** A task queue is (namespace, pipeline, stage name). Tasks of a pipeline run carry their pipeline's namespace and name; tasks queued through `POST /v1/tasks` carry none. A worker registered with a `scope` is offered only the queued tasks of that pipeline whose name it registered, and never a bare task. A worker without a `scope` is offered the tasks of its names in every scope, bare tasks included, so workers written before `queue-scope` behave as before. `maxParallel`, the rate limit window and a pause are per queue: a pause in one pipeline does not stop another pipeline's stage of the same name. The orchestrator's managed workers (ADR-0013) register with the scope of their pipeline; queue gauges (`cello_tasks` and the other task-name series) still aggregate all scopes of a task name.
- **Stop list.** The heartbeat response lists the ids from `activeTaskIds` that are no longer `assigned` to the worker, because the run was cancelled or failed. The worker cancels those handlers, drops their results and removes the ids from its active set. A result for such a task gets 409 `task_not_assigned`.
- **Timeout.** A task whose stage declares `timeout` gets a `deadline` (claim time plus the timeout) with its assignment. When it passes, the orchestrator handles the delivery like a retryable `failed` result with message `timeout` (re-queued while attempts remain, otherwise `failed`), within one `SWEEP_INTERVAL`. The worker learns from the next heartbeat (`stopTaskIds`); a result sent after the deadline gets 409.
- **Lost delivery.** A heartbeat releases every task assigned to that worker for longer than `workerTimeoutSeconds` whose id is missing from `activeTaskIds` (the poll response never arrived).
- **Release.** A released task returns to `queued` with no worker; if its `attempt` already reached the larger of the stage's `retry.maxAttempts` and `MAX_ATTEMPTS` (default 3) it becomes `failed` with `error.message` `worker lost`.
- **Result.** Accepted only while the task is `assigned` to that worker; otherwise 409 and the worker drops the result without retrying. A `failed` result re-queues the task (state `queued`, `attempt` unchanged, available again after the stage's backoff) while `attempt` is below the stage's `retry.maxAttempts`; otherwise, and for every task without a retry policy (`POST /v1/tasks`), `failed` is terminal. The poll hold also ends when a delayed task becomes due.
- **Retry and non-retryable failures.** A `failed` result with `retryable: false` ends the task `failed` whatever the stage's policy. A `retry` result asks for another delivery: while `attempt` is below the stage's `retry.maxAttempts` the task returns to `queued` and becomes claimable after `retryAfterSeconds` if sent, else after the stage's backoff; with `countAttempt: false` the delivery is given back (`attempt` is decremented) and the task is re-queued regardless of the limit, after `retryAfterSeconds` or at once. A counted `retry` with no attempts left ends the task `failed` with the sent message.

- **Errors are not payloads.** A worker must never put a task's input or output into `error.message`, nor into a thrown error or panic text a client library reports: the message is stored with the task and the run, shown to everyone who may read the run, and cut to 4096 bytes. The orchestrator keeps it out of its logs, metrics and traces (ADR-0016), but cannot tell whether it echoes data. Report what went wrong, not the data.
- **Payloads by reference (claim check).** Bodies are capped at `maxInlineBytes` (the register response repeats `MAX_BODY_BYTES`). When the orchestrator has object storage (`maxPayloadBytes` > 0, the largest payload it accepts, `MAX_PAYLOAD_BYTES`), larger payloads are stored in it and travel as references; the orchestrator is the only process that talks to object storage, and workers hold no storage credentials. A task input the orchestrator builds that is larger than `maxInlineBytes`, and a trigger input larger than that, reaches the worker as `inputRef` with `input: null`; the worker reads it with `GET .../input` before running the handler. If the object is gone the orchestrator ends the task `failed` (message `input payload not found`, never retried) and answers 404 `payload_not_found`: the worker drops the task and reports nothing. A worker whose output is larger than `maxInlineBytes` uploads it with `PUT .../output` (above `maxPayloadBytes`, or without object storage, that is 413 `payload_too_large`: report the task `failed` with `retryable: false`) and reports `succeeded` with the returned `outputRef`. Both routes need the task to be `assigned` to the worker (409 otherwise). Objects are deleted with the runs that own them (`RUN_RETENTION`, `historyLimit`). Without object storage everything stays inline and the 1 MiB cap applies as before.
- **Rate limit and pause.** A stage's `rateLimit.max` and `period` allow at most `max` claims of its task name in any interval of length `period` (every claim counts, redeliveries included); a poll that finds only tasks blocked by the limit is held until the oldest claim leaves the window. A `retry` result with `pauseStage: true` reports provider throttling: if the task's stage declares `rateLimit.pause` and its queue is not paused, no task of the queue is claimed until the pause ends, `min(initial * 2^k, max)` after the signal (`k` counts earlier pauses and resets when a task claimed after a pause succeeds), while assigned tasks keep running. A signal during a pause, or for a stage without `pause`, starts no pause. In every case the delivery is not counted and the task becomes claimable once the pause has ended and its `retryAfterSeconds`, if sent, has passed.
- **Database unavailable.** While the orchestrator cannot reach Postgres every endpoint can answer `503 {"code":"unavailable"}` with `Retry-After: 5`. Like `shutting_down` it is not an error of the worker: the session is kept (nothing expires while the database is down, and the orchestrator waits one `workerTimeoutSeconds` after it returns before it expires any worker), the worker waits `Retry-After` seconds and tries again, and heartbeats and polls simply resume. A result, an input read or an output upload that gets it is repeated after `Retry-After` seconds; the task stays assigned to the worker meanwhile.
- **Replica shutdown.** An orchestrator replica that receives SIGTERM answers every held poll, and every poll that arrives afterwards, `503 {"code":"shutting_down"}` with `Retry-After: 1`, and it claims no task for them. A worker that gets this answer keeps its session: it waits `Retry-After` seconds (1 when the header is absent) and polls again. It is not an error of the worker, it does not count towards any failure limit and it does not end the session. Through the Service the next poll reaches a replica that is not shutting down; results, heartbeats and uploads that were in flight finish within the replica's `SHUTDOWN_TIMEOUT`.
- **Drain.** `POST /v1/workers/{workerId}/drain` marks the worker `draining`: it keeps its `assigned` tasks and still heartbeats, but every poll answers `200 {"tasks":[]}` at once and the worker is not `available` (and not counted for `PerAvailableWorker` fan-out). A drained worker finishes and reports its tasks, then deregisters.
- **Deregister.** Removes the worker and puts its `assigned` tasks back in the queue immediately. The release is not counted: the deliveries are given back (`attempt` is decremented), because a worker that leaves on purpose did not fail them. A worker that is removed for silence (`workerTimeoutSeconds`) is different: its release counts the lost delivery.
- **`single-task` lifecycle.** Capacity 1. When the controller accepts the worker's first result it removes the worker; the process then exits without calling `DELETE`. The orchestrator's managed Job mode (`worker.mode: Job`, ADR-0013) runs one `single-task` worker pod per queued task.
- **Task state machine.** `queued -> assigned` (poll), `assigned -> succeeded | failed` (result), `assigned -> queued` (result `failed` with attempts left; the task waits for the stage's backoff), `assigned -> queued | failed` (release), `queued | assigned -> cancelled` (the task's run was cancelled or failed). `cancelled` is terminal.

```mermaid
stateDiagram-v2
    [*] --> queued: POST /v1/tasks
    queued --> assigned: poll (claim)
    assigned --> succeeded: result succeeded
    assigned --> failed: result failed (no attempts left)
    assigned --> queued: result failed (attempts left, after backoff)
    assigned --> queued: release (attempts left)
    assigned --> failed: release (no attempts left, "worker lost")
    queued --> cancelled: run cancelled or failed
    assigned --> cancelled: run cancelled or failed
    succeeded --> [*]
    failed --> [*]
    cancelled --> [*]
```

```mermaid
sequenceDiagram
    participant W as Worker
    participant C as Controller
    participant P as Producer
    W->>C: POST /v1/workers (name, tasks, capacity)
    C-->>W: 201 workerId + timings
    loop every heartbeatIntervalSeconds
        W->>C: POST /v1/workers/{id}/heartbeat
        C-->>W: 200 stopTaskIds
    end
    W->>C: POST /v1/workers/{id}/poll
    Note over C: no task: poll held up to pollTimeoutSeconds
    P->>C: POST /v1/tasks (name, input)
    C-->>P: 201 Task (queued)
    C-->>W: 200 {"tasks":[...]}
    Note over W: handler runs
    W->>C: POST /v1/workers/{id}/tasks/{taskId}/result
    C-->>W: 204
```

## Worker conformance

Every implementation does the following.

1. Register, listing the protocol versions the implementation speaks in `protocolVersions` (a 1.0 implementation omits the field). Retry on network error or 5xx with backoff 1s doubling to 10s; a 400 is fatal.
2. Every `heartbeatIntervalSeconds`, heartbeat with the ids of tasks received and not yet reported. For every id in the response's `stopTaskIds`, cancel its handler, drop its result and remove the id from the active set.
3. While free capacity exists, poll. For each returned task run the handler for `task.name` concurrently; no handler for that name reports `failed` with message `no handler for task <name>`; a thrown error or panic reports `failed` with its message. A client library offers handlers a way to report `retryable: false` and to request a `retry` (the Go client's `NonRetryable` and `RetryError`, the TypeScript client's `NonRetryableError` and `RetryError`).
4. A task with `inputRef` has its input fetched with `GET .../input` before its handler runs (`payload_not_found` and 409: drop the task without reporting). An output larger than the register response's `maxInlineBytes` is uploaded with `PUT .../output` and reported with `outputRef` when `maxPayloadBytes` is above 0.
5. Report each result. Retry on network error or 5xx up to 5 times with backoff 1s doubling; on 409 drop it. Remove the id from the active set afterwards.
6. On 404 `worker_not_found` from heartbeat or poll the session is lost: cancel in-flight handlers and drop their results; `long-running` registers again, `single-task` exits non-zero.
7. On SIGTERM: call `POST /v1/workers/{workerId}/drain` (best effort), stop polling, let in-flight handlers finish and report, then `DELETE` the worker and exit 0. Heartbeats continue during the drain. A client may bound the wait (the Go client's `Options.DrainTimeout`, the TypeScript client's `drainTimeoutMs`): when it elapses the handlers are cancelled and the worker deregisters, which gives the unfinished tasks back uncounted.
8. `single-task`: exit 0 after the first result is reported.
9. A worker that traces continues from the task's `traceparent` (and `tracestate`): its spans are children of the delivery span. The client libraries only expose the two values on the task.

## Client libraries

The Go SDK ([`cello-sdk-go`](https://github.com/cellodotdev/cello-sdk-go)) implements this document and runs the conformance suite below in its CI. The TypeScript SDK ([`cello-sdk-ts`](https://github.com/cellodotdev/cello-sdk-ts), `@cellodotdev/cello-sdk` on npmjs.org) does the same. The examples and conformance workers in this repository are built on both SDKs. A library names its tested cello version in its own compatibility table.

## Published files

Every release attaches three files: `worker-v1.md` (this document), `worker-v1.openapi.yaml` and `orchestrator-v1.openapi.yaml`. In the attached OpenAPI files `info.version` is the release version; in the repository it is the placeholder `0.0.0-dev`.

- `https://github.com/cellodotdev/cello/releases/download/<tag>/<file>`
- `https://github.com/cellodotdev/cello/releases/latest/download/<file>`

## Conformance suite

The repository ships a runner that checks a worker implementation against this document. It is a black box: it starts an orchestrator image, a control plane and Postgres on a Docker network, starts the worker image under test on that network, and drives the scenarios through the orchestrator API (rationale: [ADR-0011](../adr/0011-protocol-conformance-suite.md)). The orchestrator runs with `WORKER_HEARTBEAT_INTERVAL=1s`, `WORKER_TIMEOUT=4s` and `POLL_TIMEOUT=2s`; the worker must use the values the register response reports.

The worker reaches the orchestrator through a fault proxy at `CELLO_ORCHESTRATOR_URL=http://conformance:8080`. The image's default command starts a worker that:

- reads `CELLO_ORCHESTRATOR_URL`; registers `lifecycle: long-running`, `capacity: 1` and `protocolVersions` including `"1.1"`;
- handles exactly these task names:

| Task | Behaviour |
| --- | --- |
| `echo` | output = input |
| `fail` | fails with message `boom` (an ordinary, retryable failure) |
| `fatal` | fails non-retryably with message `fatal` |
| `flaky` | `attempt == 1`: asks for a counted retry (no delay, message `flaky`); otherwise output `{"attempt": <attempt>}` |
| `sleep` | waits `input.seconds` seconds, output `{"slept": <seconds>}`; ends at once when the handler is cancelled |

- exits 0 after a SIGTERM drain.

Scenarios, run in this order:

| Scenario | Checks |
| --- | --- |
| `register` | registers with the right lifecycle, capacity, tasks and protocol version although the first two registrations get 503 |
| `heartbeat` | a 10 s task is never redelivered: heartbeats arrive within `workerTimeoutSeconds` |
| `long-poll` | the worker keeps its session while idle and runs a task queued after 6 s |
| `result` | outputs round-trip, `failed` carries the message, a result that got a 500 is sent again |
| `retry` | a counted `retry` result delivers the task again with `attempt` 2 |
| `non-retryable` | `retryable: false` ends the task `failed` after one attempt although the stage allows three |
| `lost-session` | after the orchestrator forgets the worker (404) it registers again and keeps working |
| `drain` | on SIGTERM the worker finishes its task, deregisters and exits 0 |
| `cancel` | a cancelled run's handler is cancelled through the stop list and the worker takes the next task |
| `timeout` | a task past its deadline fails with `timeout` and the worker takes the next task |
| `lost-delivery` | an assignment whose poll answer was lost is given again (`attempt` 2) and the worker keeps its session |

Output: one line per scenario, `PASS <name> (<seconds>s)` or `FAIL <name>: <reason>`, then `ok: <n> passed` or `failed: <k> of <n>`. After a `FAIL`, the last 40 log lines of the worker and of the orchestrator go to standard error. The exit code is 0 when every scenario passed, 1 when one failed or the stack did not start, and 2 for bad arguments.

Run it against a worker image from any repository:

```
docker run --rm -v /var/run/docker.sock:/var/run/docker.sock \
  ghcr.io/cellodotdev/cello-conformance:<version> \
  --orchestrator-image ghcr.io/cellodotdev/cello-orchestrator:<version> \
  --worker-image <worker image>
```

- `<version>` is the release tag without `v`, the same for both images. Further flags: `--scenario <name>` (repeatable), `--worker-env KEY=VALUE` (repeatable) and `--postgres-image <ref>`.
- The worker image must be present in or pullable by the Docker daemon.
- Run the image with the Docker socket mounted and without `--hostname` or `--network host`: it attaches itself to the network it creates.

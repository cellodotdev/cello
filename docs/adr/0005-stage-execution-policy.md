# 0005. Stage execution policy

- Status: Accepted
- Date: 2026-12-05

## Context

A `Stage` declares only `name`, `image`, `command` and `fanOut`, and `fanOut` has one value, `PerAvailableWorker`. A handler failure is terminal (ADR-0002), the first failed task fails its run (ADR-0003, ADR-0004), nothing limits how long a task or a run takes, no run can be cancelled and no pipeline suspended. `MaxAttempts = 3` counts only deliveries released after a lost worker. Workloads moving from BullMQ need per-stage retries with backoff, one task per item, tolerance of partial failures, rate limits with provider-driven pauses, timeouts, cancellation, suspension and bounded history.

This ADR fixes every `Stage`, `PipelineSpec` and `PipelineStatus` field that work adds, the attempt-counting rule, and the task and run state machines, so the features can land one at a time without reshaping the CRD. It changes no code: each field names the issue that implements it, and until that issue lands the earlier behaviour stays. It supersedes "handler failures are terminal" (ADR-0002), the Failure row of ADR-0003 and the "no retry flag" part of ADR-0004, and it deprecates the Fan-out row of ADR-0003.

Two terms are used below.

- **Policy snapshot.** A run copies `spec.stages` when it starts (ADR-0003). Each task is governed by the stage in its own run's copy; a spec change affects only later runs. Tasks queued through `POST /v1/tasks` belong to no stage and have no policy.
- **Stage queue.** All tasks whose task name is the stage's `name`. Stage names are global task names today (ADR-0003), so pipelines that share a stage name share one queue. The queue narrows to one namespace and pipeline when queues are scoped.

## Decision

### Fields

Every field is optional. Durations are Go duration strings (`30s`, `5m`, `1h30m`) of at least `1s`. Integers are 32-bit. The CRD schema enforces every rule in the Validation column (bounds, enums, and CEL rules for the rules that span fields). A default marked *engine* is applied by the orchestrator, not by the schema, because a schema default would set the field on stages where its "only with" rule forbids it.

`Stage`:

| Field | Type | Default | Validation |
| --- | --- | --- | --- |
| `fanOut` | enum | none: no fan-out | `PerItem` or `PerAvailableWorker` (deprecated); not on the first stage |
| `batchSize` | integer | 1 (engine) | 1 to 10000; only with `fanOut: PerItem` |
| `maxParallel` | integer | none: unlimited | at least 1 |
| `retry` | object | none: no retry | |
| `retry.maxAttempts` | integer | required in `retry` | 1 to 100 |
| `retry.backoff` | object | none: retry at once | |
| `retry.backoff.type` | enum | required in `backoff` | `Fixed` or `Exponential` |
| `retry.backoff.initial` | duration | required in `backoff` | at least `1s` |
| `retry.backoff.max` | duration | none: no cap | only with `type: Exponential`; at least `initial` |
| `timeout` | duration | none: no limit | at least `1s` |
| `failurePolicy` | enum | `FailFast` (schema; the engine reads an absent value as `FailFast`) | `FailFast` or `Continue`; `Continue` only on a stage with `fanOut` |
| `maxFailedPercent` | integer | 100 (engine) | 0 to 100; only with `failurePolicy: Continue` |
| `rateLimit` | object | none: no limit, no pause | sets `max` and `period`, or `pause`, or all three |
| `rateLimit.max` | integer | none | at least 1; set together with `period` |
| `rateLimit.period` | duration | none | at least `1s`; set together with `max` |
| `rateLimit.pause` | object | none: workers cannot pause the stage | |
| `rateLimit.pause.initial` | duration | required in `pause` | at least `1s` |
| `rateLimit.pause.max` | duration | required in `pause` | at least `initial` |

`PipelineSpec`:

| Field | Type | Default | Validation |
| --- | --- | --- | --- |
| `suspend` | boolean | `false` (schema) | |
| `runTimeout` | duration | none: no limit | at least `1s` |
| `historyLimit` | object | none: the orchestrator-wide retention age applies | sets `succeeded`, `failed` or both |
| `historyLimit.succeeded` | integer | none | at least 0 |
| `historyLimit.failed` | integer | none | at least 0; counts `failed` and `cancelled` runs |

`PipelineStatus`:

| Field | Type | Meaning |
| --- | --- | --- |
| `status.stages` | list keyed by `name` | One entry per stage that has status to report. Worker readiness counts join the same entries. |
| `status.stages[].name` | string, required | A stage name of the pipeline. |
| `status.stages[].pausedUntil` | timestamp | When the stage queue's pause ends; absent when the queue is not paused. |
| condition `Suspended` | condition | `True` with reason `Suspended` while `spec.suspend` is true, otherwise `False` with reason `NotSuspended`. |
| print column `Suspended` | boolean, `.spec.suspend` | Shown by `kubectl get pipelines`. |

Cancellation, run retry, priority, the concurrency key, worker drain and task metadata add no CRD field: they are API routes, request headers or protocol fields.

Every field in one Pipeline:

```yaml
apiVersion: cello.dev/v1alpha1
kind: Pipeline
metadata:
  name: match-scoring
spec:
  schedule: "0 3 * * *"
  suspend: false
  runTimeout: 6h
  historyLimit:
    succeeded: 5
    failed: 20
  stages:
    - name: score-matches
      image: registry.example.com/acie/worker:1.4.0
      timeout: 5m
    - name: score-user
      image: registry.example.com/acie/worker:1.4.0
      fanOut: PerItem
      batchSize: 1
      maxParallel: 4
      timeout: 2m
      retry:
        maxAttempts: 3
        backoff:
          type: Exponential
          initial: 30s
          max: 10m
      failurePolicy: Continue
      maxFailedPercent: 5
      rateLimit:
        max: 1000
        period: 1s
        pause:
          initial: 30s
          max: 5m
    - name: collect-scores
      image: registry.example.com/acie/worker:1.4.0
```

### Semantics

- **`fanOut: PerItem`.** Every output of the previous stage must be a JSON array. The items are concatenated in batch order and split into `ceil(items / batchSize)` tasks; each task input is a JSON array of up to `batchSize` items, also when `batchSize` is 1. Zero items create no task: the stage completes at once with output `[]`.
- **`fanOut: PerAvailableWorker`.** Deprecated. It keeps its ADR-0003 behaviour in `v1alpha1`, with the worker-count sizing change while it exists, and is not carried into the next API version. New pipelines use `PerItem` with `maxParallel`.
- **`maxParallel`.** A task is claimed only while fewer than `maxParallel` tasks of its stage queue are `assigned`. It is valid on any stage and counts across runs.
- **`retry`.** `maxAttempts` is the number of counted deliveries a task may use (see Attempt counting). The delay before the next delivery after counted attempt `n` fails is `initial` for `Fixed` and `min(initial * 2^(n-1), max)` for `Exponential`, with no jitter. A worker's `retryAfterSeconds` replaces that delay for one retry. A waiting task stays `queued` with a not-before time.
- **`timeout`.** Limits one delivery, measured from the claim. An expired delivery is handled like a retryable `failed` result with message `timeout`.
- **`runTimeout`.** Measured from the run's latest entry into `running`. An expired run ends `failed` with message `run timeout`.
- **`failurePolicy`.** With `FailFast` the run fails as soon as one task of the stage ends `failed`. With `Continue` the stage waits until every task is `succeeded` or `failed`; then the run fails if `failed tasks * 100 / tasks` is greater than `maxFailedPercent`, otherwise the stage completes. The next stage receives only the successful outputs, in batch order (an empty array when none succeeded). Failures are counted per task, not per item.
- **`rateLimit.max` and `period`.** At most `max` claims of the stage queue happen in any interval of length `period`. Every claim counts, redeliveries included.
- **`rateLimit.pause`.** A worker reports provider throttling with result `retry` and `pauseStage: true`. If the task's stage declares `pause` and its queue is not paused, the queue is paused: no task of it is claimed until the pause ends, while tasks already assigned keep running. The pause lasts `min(initial * 2^k, max)`, where `k` is the number of pauses of the queue since the last reset; `k` resets to 0 when a task claimed after the latest pause ended reports `succeeded`. A signal that arrives while the queue is paused, or for a stage without `pause`, starts no pause. In every case the signalling task is re-queued without counting the delivery and becomes claimable once the pause has ended and its `retryAfterSeconds`, if sent, has passed. `pauseStage` is a boolean; it replaces the `pauseStageSeconds` field drafted earlier.
- **`suspend`.** While true, schedule ticks start no run and are not saved up: after resuming, the next run is the first cron time after the resume. The trigger endpoint answers 409 `pipeline_suspended`. Runs already running continue through all their stages; cancelling or retrying an existing run still works.
- **`historyLimit`.** For an outcome whose count is set, the pipeline keeps that many of its newest finished runs and the orchestrator-wide retention age does not apply to that outcome. The pruner and the age are described in ADR-0006.
- **Limits and snapshots.** `maxParallel`, `rateLimit` and pauses act on the stage queue, across runs. Each task is checked against the values in its own policy snapshot.
- **Finished runs.** When a run ends `failed` or `cancelled`, its `queued` and `assigned` tasks become `cancelled`. This takes effect when the `cancelled` state exists; until then siblings of a failed task finish untouched, as today.

### Attempt counting

One counter, `attempt`, and two limits.

- Every claim increments `attempt`. It is the number of counted deliveries and is what workers receive (1-based).
- A delivery is **not counted**, and `attempt` is decremented when the task is re-queued, in two cases: a `retry` result with `countAttempt: false` or `pauseStage: true`, and release by a graceful deregister.
- **Handler failures** are a `failed` result, a `retry` result that counts, and a stage timeout. The task is re-queued with the retry delay while `attempt < retry.maxAttempts`; a stage without `retry` has `maxAttempts` 1. Otherwise it ends `failed`.
- A `failed` result with `retryable: false` ends the task `failed` whatever the policy.
- **Lost deliveries** are assignments released because the worker stopped heartbeating or never received the poll response. The task is re-queued at once, without backoff, while `attempt < max(retry.maxAttempts, MaxAttempts)`; otherwise it ends `failed` with message `worker lost`. `MaxAttempts` is the orchestrator-wide value, 3 by default.
- Both kinds of delivery draw on the same counter: a lost delivery uses up one of the stage's attempts.
- A run retry resets `attempt` to 0 on the tasks it re-queues.

A stage without `retry` therefore behaves as today: the first handler failure is final and a lost delivery is redelivered up to three deliveries.

### Task states

States: `queued`, `assigned`, `succeeded`, `failed` and the new `cancelled`. No other state is added: a task waiting for a retry is `queued` with a not-before time, and a timeout ends in `failed`.

| From | To | When | `attempt` |
| --- | --- | --- | --- |
| (new) | `queued` | a stage is queued, or `POST /v1/tasks` | 0 |
| `queued` | `assigned` | claim: the not-before time has passed, the stage queue is not paused, and `rateLimit` and `maxParallel` allow it | +1 |
| `assigned` | `succeeded` | result `succeeded` | |
| `assigned` | `queued` | handler failure with `attempt < retry.maxAttempts` | unchanged |
| `assigned` | `failed` | handler failure with `attempt >= retry.maxAttempts`, or result `failed` with `retryable: false` | unchanged |
| `assigned` | `queued` | result `retry` that is not counted | -1 |
| `assigned` | `queued` | graceful deregister of the worker | -1 |
| `assigned` | `queued` | lost delivery with `attempt < max(retry.maxAttempts, MaxAttempts)` | unchanged |
| `assigned` | `failed` | lost delivery otherwise (`worker lost`) | unchanged |
| `queued`, `assigned` | `cancelled` | the task's run ends `failed` or `cancelled` | unchanged |
| `failed`, `cancelled` | `queued` | run retry: the tasks of the failed stage | reset to 0 |

`succeeded` is terminal. `failed` and `cancelled` are left only by a run retry. A result for a task that is not `assigned` to the reporting worker gets 409 `task_not_assigned`; workers learn about timed-out and cancelled assignments from the heartbeat response.

### Run states

States: `running`, `succeeded`, `failed` and the new `cancelled`. Suspension is a pipeline setting, not a run state, and cancellation has no intermediate state.

| From | To | When |
| --- | --- | --- |
| (new) | `running` | a schedule tick or a trigger call, on a pipeline that is not suspended |
| `running` | `succeeded` | the last stage completes |
| `running` | `failed` | a task ends `failed` in a `FailFast` stage; a `Continue` stage exceeds `maxFailedPercent`; `runTimeout` expires; a stage's input cannot be built |
| `running` | `cancelled` | `POST /v1/runs/{runId}/cancel` |
| `failed` | `running` | `POST /v1/runs/{runId}/retry` |

`succeeded` and `cancelled` are terminal. Cancelling a finished run changes nothing and returns its state. Retrying a run that is not `failed` is refused with 409.

### Options considered

| Decision | Options | Chosen | Why |
| --- | --- | --- | --- |
| Attempt counting | (a) one counter, two limits; (b) one counter, one limit `retry.maxAttempts`; (c) separate counters for failures and lost deliveries | (a) | (b) makes a stage without `retry` fail on its first lost worker, which changes today's behaviour. (c) needs a second column and protocol field for little gain. |
| Where retry is declared | (a) `stage.retry`; (b) a pipeline-wide default that stages inherit; (c) retries inside the worker only | (a) | Stages differ in how safe a retry is; one place to read avoids inheritance rules; worker-side retries do not survive a worker crash. |
| Waiting for a retry | (a) `queued` with a not-before time; (b) a new `retrying` state | (a) | The claim query gains one predicate and every reader keeps four live states. |
| Fan-out shape | (a) `fanOut` stays a string enum, `batchSize` and `maxParallel` are stage fields; (b) `fanOut` becomes an object with `mode`, `batchSize`, `maxParallel` | (a) | Existing manifests stay valid, and `maxParallel` also applies to stages that do not fan out. |
| `PerAvailableWorker` | (a) keep as a supported mode; (b) deprecate; (c) remove now | (b) | Its batch count depends on which workers are registered at queue time, which `PerItem` with `maxParallel` avoids; removing it now would break existing pipelines. |
| Scope of `maxParallel` and `rateLimit` | (a) the stage queue, across runs; (b) each run separately | (a) | The limits protect a provider or size a worker Deployment, and both are shared by all runs. |
| Partial failure | (a) `failurePolicy` plus `maxFailedPercent`, judged when every task is terminal; (b) an absolute `maxFailed` count; (c) fail as soon as the share is exceeded | (a) | A percentage holds for any fan-out size; sibling tasks are independent, so they finish before the stage is judged. |
| Timeouts | (a) `stage.timeout` per delivery, ending in `failed` with message `timeout`; (b) one budget per task across attempts; (c) a new `timed_out` state | (a) | A per-delivery limit composes with retry, and a timeout is one more handler failure, so it needs no state. |
| Rate limit | (a) `rateLimit.max` per `period`, enforced at claim; (b) limiting inside each worker | (a) | Only the orchestrator sees all workers of a stage. |
| Pause length | (a) declared in the Pipeline as `rateLimit.pause`, doubled by the orchestrator; (b) sent by the worker with each signal | (a) | The doubling state is shared by all workers of the stage and belongs next to the pause itself; operators tune it per environment in the Pipeline. |
| Cancellation | (a) `queued` and `assigned` tasks become `cancelled` at once; (b) a `cancelling` state until workers acknowledge | (a) | A worker may never answer; late results are already refused with 409. |
| Tasks of a failed run | (a) cancel them; (b) leave them running | (a) | Work for a run that cannot succeed wastes workers, and a timed-out run must leave nothing behind. |
| Suspension | (a) `spec.suspend`; (b) an annotation; (c) removing `spec.schedule` | (a) | It is declarative, visible in `kubectl get`, and also blocks triggers. |
| History | (a) `spec.historyLimit` with `succeeded` and `failed`; (b) flat `successfulRunsHistoryLimit` and `failedRunsHistoryLimit`; (c) a per-pipeline age | (a) | One object groups the setting; the age stays an orchestrator-wide default. |
| Showing a pause | (a) `status.stages[].pausedUntil`; (b) a condition; (c) the HTTP API only | (a) | A pause belongs to one stage, and per-stage status is also where worker readiness goes. |

## Consequences

- The implementing issues add their fields exactly as listed here and run `make generate`; none changes a field another one added.
- `attempt` no longer means "deliveries" but "counted deliveries"; the protocol spec changes with it.
- With one counter, lost deliveries use up a stage's retry attempts, and a task can fail without its handler having run `maxAttempts` times.
- Deliveries that are not counted have no limit of their own; `runTimeout` is the bound for a stage that is paused or rate limited for long.
- Pipelines that share a stage name share `maxParallel`, `rateLimit` and pauses until queues are scoped.
- A spec change does not affect running runs; tasks of runs started under different specs are each checked against their own values.
- `FailFast` cancels sibling tasks once the `cancelled` state exists, and a run retry must re-queue the `cancelled` tasks of the failed stage as well as the `failed` ones.
- Workers signal throttling with `pauseStage: true` and no longer choose the pause length; The stage pause and the rate-limit reference pipeline use `rateLimit.pause`.
- `PerAvailableWorker` gets no new behaviour beyond the worker-count sizing change; examples move to `PerItem` when it exists.
- The `tasks` and `runs` state CHECK constraints gain `cancelled` through a migration.

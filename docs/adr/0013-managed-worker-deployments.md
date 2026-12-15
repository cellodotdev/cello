# 0013. Orchestrator-managed worker deployments

- Status: Accepted
- Date: 2026-12-07

## Context

Workers were hand-written Deployments and Jobs next to the Pipeline. Their image, replica count and concurrency were declared twice, drifted from `Stage.image`, and never followed the queue. This decision makes the orchestrator create and scale the worker pods of each Pipeline, with worker count and concurrency declared once, in the stage spec.

## Decision

### Ownership

| Option | Outcome |
| --- | --- |
| Hand-written Deployments | Rejected. Replicas and image are duplicated outside the Pipeline, they never scale, and they drift from `Stage.image`. |
| A Job per task as the default | Rejected. Thousands of tasks per dispatch would mean thousands of pod starts and heavy API and scheduler load. Kept as the opt-in `worker.mode: Job`. |
| Orchestrator-owned Deployments | Chosen. One per stage with a `worker` block, with a controller owner reference to the Pipeline, so garbage collection deletes them with it. |

### Naming and labels

- Managed objects carry `app.kubernetes.io/managed-by: cello-orchestrator`, `app.kubernetes.io/part-of: cello`, `app.kubernetes.io/name: cello-worker`, `cello.dev/pipeline` (the pipeline name, shortened to 63 characters) and `cello.dev/stage` (the stage name). The Deployment selector is `managed-by`, `cello.dev/pipeline` and `cello.dev/stage`.
- `shorten(s, limit)` returns `s` when it fits. Otherwise it returns `s[:limit-9]` with trailing `-` and `.` trimmed, then `-` and the first 8 hex characters of `sha256(s)`.
- The resource name is `shorten(pipeline with "." replaced by "-" + "-" + stage, 47)`. The 47-character cap keeps pod names (Deployment name + `-<10>-<5>`) at most 63 characters, so the SDK's default worker name (the hostname) equals the pod name. The autoscaler relies on that equality to match pods to registered workers.
- The pod template carries the annotation `cello.dev/template-hash`. The reconciler rewrites a Deployment's template only when the hash differs.
- The manager cache is restricted to objects labelled `managed-by: cello-orchestrator`. A Deployment with the wanted name that is not owned by the Pipeline is left alone and logged.

### RBAC gained

Today the orchestrator's role covers `pipelines` and `pipelines/status`. It gains `deployments` (get, list, watch, create, update, patch, delete), `pods` (get, list, watch, patch; patch is for `controller.kubernetes.io/pod-deletion-cost`) and `jobs` (get, list, watch, create, delete). The grant is a cluster-wide ClusterRole; restricting it to namespaces is left to a later change.

### Queue identity

A queue is (namespace, pipeline, stage). Registration gains an optional `scope` (`namespace`, `pipeline`). Scoped workers claim only their own queue. Unscoped workers keep claiming by task name across all scopes. Bare tasks (`POST /v1/tasks`) are unscoped. `maxParallel`, rate-limit windows and pauses are per queue. This supersedes ADR-0003's "two pipelines whose stages share a name share workers" for scoped workers.

### Single-task stages

Optional `worker.mode: Job` creates one Job per queued task, capped by the stage's (required) `maxParallel`, with `backoffLimit: 0` and `ttlSecondsAfterFinished` from `WORKER_JOB_TTL`. The image must register the `single-task` lifecycle.

### `Stage.image` and `Stage.command`

With a `worker` block they are the container `image` and `command` (entrypoint override; there is no args field) of every managed pod, Deployment or Job. Without one they stay descriptive: the orchestrator runs nothing for that stage.

### Autoscaling

- `desired = clamp(ceil(min(queued+assigned, maxParallel?) / capacity), min, max)`.
- Scale up at once. Scale down only after `WORKER_SCALE_DOWN_COOLDOWN` in which the higher count was not needed.
- A leader-only loop runs every `WORKER_AUTOSCALE_INTERVAL` and is also woken by `NOTIFY cello_tasks`.
- The autoscaler is the only writer of `spec.replicas`. The reconciler writes only the template, which the hash annotation gates, and sets `replicas = min` on creation.

### Rollout safety

- The pod's `terminationGracePeriodSeconds` is the declared value or 30, raised to the stage timeout plus 15 seconds when a timeout is set.
- `CELLO_WORKER_DRAIN_TIMEOUT_SECONDS` is the grace period minus 10, so the worker finishes draining before the kubelet kills it.
- Strategy is RollingUpdate with `maxSurge: 25%` and `maxUnavailable: 0`.
- Before a scale-down the autoscaler sets each pod's `controller.kubernetes.io/pod-deletion-cost` to its number of active tasks, so the ReplicaSet removes idle pods first.

### Suspend

A suspended pipeline's queued tasks are not claimed (all stages, managed or not). Assigned tasks finish. Managed Deployments go to 0 once nothing is assigned, overriding `min`. Held tasks run after resume. This supersedes ADR-0005's "Runs that are already running continue" for queued tasks.

### Injected env contract

Cello variables are appended after `worker.env`, so they win.

| Var | Value |
| --- | --- |
| `CELLO_ORCHESTRATOR_URL` | `WORKER_ORCHESTRATOR_URL` of the orchestrator |
| `CELLO_WORKER_CAPACITY` | `worker.capacity` (Job mode: `1`) |
| `CELLO_TASK_NAME` | stage name |
| `CELLO_WORKER_DRAIN_TIMEOUT_SECONDS` | grace period − 10 |
| `CELLO_WORKER_NAMESPACE`, `CELLO_WORKER_PIPELINE` | namespace and name of the Pipeline |

### Credentials

Decided by [ADR-0014](0014-authentication-and-authorization.md): a projected ServiceAccount token volume; a later change adds it.

## Consequences

- Applying a Pipeline creates its workers; deleting it removes them. Example pipelines no longer carry worker manifests.
- The orchestrator needs write access to Deployments, Pods and Jobs, a wider grant than before.
- Workers must run SDK v0.2.0 or later to read the scope and drain timeout from the environment.
- Queue claims, pauses and rate windows change shape (a migration), and existing pipeline pauses and rate windows start over at upgrade.

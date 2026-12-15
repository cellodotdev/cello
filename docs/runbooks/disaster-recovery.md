# Disaster recovery

How to bring cello back after the database or the cluster is lost, what a restore does and does not give back, and what to expect afterwards. Install and upgrade: [`../integration.md`](../integration.md); database roles, TLS and migrations: [`../ENGINEERING.md`](../ENGINEERING.md) §5.

## Scope

- **Run state lives only in Postgres.** Runs, tasks, run events, the worker registry and the schedule state are rows; nothing else holds them.
- **Definitions live only in the cluster or in Git.** A Pipeline is a Kubernetes object; the orchestrator keeps a copy of it in Postgres but rebuilds that copy from the cluster.
- **Payload objects live only in S3** when `S3_ENDPOINT` is set: large inputs and outputs are stored in the bucket and the rows hold their keys.

Back up Postgres (continuous WAL archiving with point-in-time recovery, or `pg_dump`), keep your Pipelines and values in Git, and back up or version the bucket together with the database.

## What a restore recovers

| Table | Recovered | Notes after a point-in-time restore |
| --- | --- | --- |
| `pipelines` | yes | The stored copy of each Pipeline, its acceptance and `next_run_at`; reconciled from the cluster at startup. |
| `runs` | yes | Runs, their stage and state, and `idempotency_key` (unique per pipeline, so a retried trigger with a known `Idempotency-Key` still returns the same run); runs and triggers made after the restore point are gone. |
| `tasks` | yes | Task state as of the restore point: a task that finished afterwards is `assigned` again, one that was queued afterwards does not exist. |
| `task_claims` | yes | The rate limit windows; stale windows only delay or admit a few tasks. |
| `stage_queues` | yes | Queue pauses and their back-off counters. |
| `workers` | yes, but stale | `last_seen_at` is the restore point, so every restored worker is older than `WORKER_TIMEOUT` and expires at the first sweep. |
| `run_events` | yes | History up to the restore point; `seq` continues from the restored identity value. |
| `goose_db_version` | yes | The schema version of the restore point. The migration hook brings it up to the deployed chart. |
| Schedule state (`pipelines.next_run_at`) | yes | The next due time as of the restore point, see "Behaviour after a restore". |
| Idempotency keys (`runs.idempotency_key`) | yes | As for `runs`. |
| **Not recovered** | | |
| Pipeline objects | no | Re-applied from Git (Argo CD sync) or still in the cluster. |
| Secrets (database URL, CA, receiver URLs) | no | Recreate them; they are never in the database. |
| Images (orchestrator, workers) | no | Pull from the registry; pin workers by digest. |
| Objects in the S3 bucket | no | Back up the bucket. When the bucket and the database are restored to different points in time, a task or run whose `input_ref` or `output_ref` has no object fails with `input payload not found`. |
| The leader Lease | no | It is a Kubernetes object (`<fullname>-leader` in the release namespace), not a row of the database: a restore neither needs nor changes it, and the replicas elect a leader as usual. |

## Restore procedure

### Dev (kind)

```sh
K="kubectl --context kind-cello -n cello"
$K exec postgres-0 -- pg_dump -Fc -U cello -d cello -f /tmp/cello.dump      # backup
$K scale deploy/orchestrator --replicas=0
$K exec postgres-0 -- sh -c 'psql -U cello -d postgres -c "DROP DATABASE cello WITH (FORCE)" -c "CREATE DATABASE cello" &&
  pg_restore -U cello -d cello --no-owner /tmp/cello.dump'                   # restore
$K scale deploy/orchestrator --replicas=1
```

Keep the dump outside the pod for anything but a rehearsal (`kubectl cp`).

### Staging (CloudNativePG)

Recover into a new `Cluster` from the backup and WAL archive of the old one (CNPG 1.x; field names from the CloudNativePG recovery documentation, `bootstrap.recovery` and `recoveryTarget.targetTime`):

```yaml
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata:
  name: cello-db-restored
spec:
  instances: 3
  storage:
    size: 20Gi
  bootstrap:
    recovery:
      source: origin
      recoveryTarget:
        targetTime: "2026-12-07 11:14:21+00"   # just before the loss; omit to replay all archived WAL
  externalClusters:
    - name: origin
      plugin:                                 # the Barman Cloud plugin; older CNPG 1.x uses barmanObjectStore here
        name: barman-cloud.cloudnative-pg.io
        parameters:
          barmanObjectName: cello-db-backup
          serverName: cello-db
```

When the new cluster is ready, its read-write Service is `cello-db-restored-rw` and its application credentials are in the Secret `cello-db-restored-app`. Use them in the `DATABASE_URL` Secret of the release (with `sslmode=verify-full` and the new cluster's CA, [`../ENGINEERING.md`](../ENGINEERING.md) §5).

### Production (managed Postgres)

Use the provider's point-in-time restore to a new instance (never over the old one), wait until it is available, and take its connection string for the `DATABASE_URL` Secret.

### Every environment

1. Scale the orchestrator to 0: `kubectl -n cello scale deploy/orchestrator --replicas=0` (with Argo CD disable auto-sync for the Application first, or it scales the Deployment back up).
2. Restore the database as above.
3. Point the `DATABASE_URL` Secret (and `migrations.database.existingSecret`, if used) at the restored instance.
4. Run the migration hook with the same chart version through `helm upgrade` or an Argo CD sync. It is a no-op when the restore point is at the current schema and migrates forward otherwise.
5. Scale back up (the sync does it) and check `GET /readyz`, `GET /v1/runs` and `GET /v1/workers`.

## Pipeline definitions

Pipelines are recovered by an Argo CD sync from Git. At startup the orchestrator reconciles every Pipeline in the cluster, which rewrites the stored copy, the acceptance and `next_run_at` of each one, so a Pipeline that exists in the cluster needs no manual step even if its row is missing or stale.

## Behaviour after a restore

Derived from `internal/workers/reaper.go`, `internal/workers/handler.go` and `internal/pipelines/engine.go`, and confirmed in the rehearsal below (the schedule case by a manual observation).

- **Restored workers expire, and so do their tasks' assignments.** The reaper (every `SWEEP_INTERVAL`, 5 s) removes workers silent for longer than `WORKER_TIMEOUT` (30 s), but only after a grace of one `WORKER_TIMEOUT` from the moment it starts (it does the same when it becomes the leader and after a database outage, so that workers that could not heartbeat are not expired the instant they could). The restored rows carry the restore point as `last_seen_at`, so all of them expire at the first sweep after the grace, about 30 s after the orchestrator started (when the backup is older than 30 s), and their assigned tasks are released (`task_released` events) and queued again, or failed when their attempts are spent. Live workers that heartbeat within the grace are refreshed and stay.
- **Live workers re-register.** A worker whose id is in the restored table and that heartbeats within the grace keeps its id; its first heartbeat releases the restored assignments it no longer holds (`task_released`, reason `session_lost`). A worker whose id is not in the restored table, or was just expired, gets 404 `worker_not_found` on its next heartbeat or poll and registers again under a new id (client rule 6 of [`../protocol/worker-v1.md`](../protocol/worker-v1.md)): a `long-running` worker drops the results of its in-flight handlers and registers again, a `single-task` worker (a Job pod) exits non-zero and its Job is retried by Kubernetes. No operator action is needed.
- **Running runs continue.** The engine advances every `running` run from the restored task state: stages whose tasks are gone from the table are queued again, assigned tasks that were released run again. Work done after the restore point is done a second time, so side effects of tasks are repeated: tasks must be idempotent.
- **A schedule that came due during the outage starts exactly one run.** `next_run_at` of a pipeline that passed while the orchestrator was down is due at the first tick; the engine starts one run with the stale `scheduledAt` and computes the next `next_run_at` from now (`startRun` in `engine.go`), so the occurrences missed in between are skipped, not replayed.

## Rehearsal on kind

`make restore-rehearsal` rehearses the Dev procedure above against the orchestrator built from the checkout (chart `replicaCount: 2`, `WORKER_TIMEOUT=15s`, Postgres 17.5), on a throwaway kind cluster, and fails when an expectation below does not hold. Its log is `.build/rehearsal/restore.log`.

1. Triggers a run of ten 20 s tasks on each of two pipelines, `live` and `dead`, and waits until both have assigned tasks.
2. Takes `pg_dump -Fc` in the Postgres pod at that moment: 4 assigned tasks and 4 workers.
3. Lets both runs finish (`succeeded`).
4. Scales the orchestrator to 0 and the worker Deployments of `dead` to 0 (the workers of a restore into a new cluster are gone), drops and recreates the database, `pg_restore`s the dump, grants the roles again with [`../postgres-roles.sql`](../postgres-roles.sql) and scales the orchestrator to 2.

| Check | Expected | Observed (2026-12-08) |
| --- | --- | --- |
| Restored runs | both runs `running` again | `running` and `running` when the orchestrator became ready, both `succeeded` afterwards |
| Task release, `live` | `task_released` with reason `session_lost`: the live workers kept their ids and no longer hold the restored assignments | reason `session_lost` |
| Task release, `dead` | `task_released` with reason `expired` | reason `expired` |
| Workers expire | the 2 restored workers of `dead` expire one `WORKER_TIMEOUT` after the reaper starts, not at the first sweep | `expired workers count=2` 15 s after the leader's container started |
| Live workers | keep their ids: their heartbeats refresh the restored rows within the grace | the same 2 ids before and after |
| Replacement workers | the `dead` pipeline's new pods register under new ids | 2 new ids |
| Missed schedule | one run with the stale `scheduledAt`, next run computed from now | Not part of the script. Observed by hand on the Tilt dev cluster on 2026-12-08 during an outage without a restore: the orchestrator was down from 08:17:03 to 08:24:33, across the `*/3` occurrences 08:18, 08:21 and 08:24; one run started at 08:24:34 with `scheduledAt` 08:18:00 and none for 08:21 or 08:24; `next_run_at` became 08:27:00 |

## Links

- [`../integration.md`](../integration.md): install, secrets, upgrades.
- [`../ENGINEERING.md`](../ENGINEERING.md): database roles, TLS, migrations and rollback.

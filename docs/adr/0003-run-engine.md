# 0003. Run engine

- Status: Accepted
- Date: 2026-12-05

## Context

Pipelines were only mirrored into Postgres; nothing ran them. Pipelines must run on a cron schedule, and a stage must be able to split its input across the workers available for it. This supersedes ADR-0002's consequence that tasks enter only through `POST /v1/tasks`.

## Decision

| Area | Decision | Rationale |
| --- | --- | --- |
| Cron parsing | `github.com/robfig/cron/v3` (`ParseStandard`, evaluated in UTC) | Cron grammar, `@every` and next-time computation are subtle; the stdlib has none. This is the only new Go dependency. |
| Run state | `runs` table in Postgres; tasks of a run carry `run_id`, `stage_index`, `batch_index` | Runs survive orchestrator restarts (ADR-0001); `UNIQUE (run_id, stage_index, batch_index)` makes queueing a stage idempotent. |
| Engine | A polling loop (`Engine`, every second) on the leader | Same shape as the worker reaper; a tick is idempotent, so a crash between two steps is repaired on the next tick. |
| Schedule ticks | `pipelines.next_run_at` is advanced and the run inserted in one statement | Exactly one run per cron time, even across replicas; a missed tick yields one catch-up run. |
| Concurrency | `spec.concurrencyPolicy` `Forbid` (default) or `Allow` | Forbid skips a due run while an earlier one runs. |
| Stage to task | A stage's `name` is the task name its workers register | Reuses worker protocol v1 unchanged; worker Deployments stay separate. |
| Fan-out | `fanOut: PerAvailableWorker` splits the previous stage's output array into one contiguous batch per worker that handles the stage name and has free capacity when the previous stage finishes (sizes differ by at most one; at least one batch) (deprecated by ADR-0005) | Spreads work without pinning batches to workers; workers still claim by polling. |
| Failure | A run fails on its first failed task; no run-level retry (superseded by ADR-0005) | Task-level retry is already in the protocol (`MaxAttempts`). |

## Consequences

- Stage names are global task names; two pipelines whose stages share a name share workers.
- Batches are claimed by polling, so a fast worker may take more than one batch.
- Runs are never pruned (superseded by [ADR-0006](0006-run-retention.md)); deleting a pipeline deletes its runs and their tasks.
- Schedules are in UTC only.

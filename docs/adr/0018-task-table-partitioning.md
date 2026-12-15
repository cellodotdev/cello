# 0018. No partitioning of the tasks table

- Status: Accepted
- Date: 2026-12-08

## Context

`tasks` is the largest table: one row per delivery unit of every stage of every run, kept until retention deletes the run ([ADR-0006](0006-run-retention.md)). A busy installation reaches millions of rows (a run of 50 tasks every few seconds adds a million a day). The review of the database for the reliability epic measured every query of the pipeline and worker stores against 1,012,750 tasks ([`../performance.md`](../performance.md)) and asked whether the table should be partitioned.

## Decision

**Do not partition `tasks`.**

- Retention deletes by run, in batches (`PrunableRuns`, `DeleteRuns`): rows of one run are spread over every time range, so a partition by `created_at` could be dropped only when every run in it is gone, and the delete by run stays.
- The unique key `(run_id, stage_index, batch_index)` is what makes enqueueing idempotent, and claims, results and releases address a task by id or by run. Postgres requires the partition key in every unique index, so a time partition would turn `tasks_pkey` and that key into `(…, created_at)` keys, and every lookup by id would have to name a time range or scan all partitions.
- Claims span time: a queued task is claimed by priority and age whatever partition it sits in, so the claim queries would visit every partition that holds queued rows. The partial indexes `tasks_claim_idx` and `tasks_scoped_claim_idx` already contain only the queued rows, which are few whatever the table holds.
- The measured plans need none of it. At about a million tasks the claim, list and prune queries all use indexes; the slowest query of the whole set takes 34 ms, and none reads `tasks` sequentially (`make db-explain` fails when one does).
- The costs that partitioning would address (vacuum time and bloat) are handled with per-table autovacuum settings (`tune_task_and_worker_autovacuum`), which keep each vacuum small and frequent.

## Options considered

- **None (chosen).** Nothing to migrate or maintain; every plan and constraint stays as it is.
- **Range partitioning by `created_at`, old partitions detached when pruned.** Cheap retention in principle, but see above: retention works per run, the unique key and the id lookups need the partition key, and claims visit every partition with queued rows.
- **Hash partitioning by `run_id`.** Keeps the unique key (it contains `run_id`) and spreads vacuum work, but not the lookups by id, and it gives retention nothing: a run's rows live in one partition, but the partitions are never dropped.

## Consequences

- Retention keeps deleting by run in batches. A prune pass has to keep up with the insert rate; the `CelloQueueStatsStale` and run metrics show when it does not.
- Revisit when any of these holds: `tasks` exceeds 50 million rows; a prune pass cannot keep up with retention; an autovacuum of `tasks` runs longer than an hour; a claim, list or prune plan regresses to a sequential scan of `tasks` (`make db-explain` reports it). Then measure again before choosing between the options above.

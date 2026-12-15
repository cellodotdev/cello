# 0006. Run retention

- Status: Accepted
- Date: 2026-12-06

## Context

Runs and their tasks were kept forever (ADR-0003), and so were idempotency keys (ADR-0004). A busy pipeline grows the database without bound: one run of a 10,000-item fan-out leaves 10,000 task rows with their inputs and outputs. Tasks queued through `POST /v1/tasks` belong to no run and also never go away. ADR-0005 reserved `spec.historyLimit` for this.

## Decision

| Area | Decision | Rationale |
| --- | --- | --- |
| Age | Finished runs (`succeeded`, `failed`, `cancelled`) older than `RUN_RETENTION` are deleted. Default `168h` (7 days); `0` disables the age rule; otherwise 1m to 87600h. | Seven days covers a weekend and a long incident review. The value is an orchestrator setting, not a CRD field, so one operator choice covers every pipeline. |
| Count | `spec.historyLimit.succeeded` and `.failed` (`failed` counts `failed` and `cancelled` runs) keep the newest N finished runs of the outcome and delete the rest. An outcome with a limit ignores the age rule. | Pipelines that run every minute need "the last 5", not "the last 7 days"; a rarely failing pipeline wants to keep its failures longer than the age. The limit overrides the age in both directions. |
| Mechanism | One `Pruner` Runnable on the leader, every `PRUNE_INTERVAL` (default 1m): select up to `PRUNE_BATCH_SIZE` (default 100) run ids, delete them, repeat until a batch comes back short. | Deleting a run cascades to its tasks (`ON DELETE CASCADE`), up to 10,000 rows per run, so the work is batched to keep transactions short and locks brief. Only the leader prunes: concurrent pruners would only fight over the same rows. |
| Order | Oldest first. The age rule uses `runs_finished_idx (finished_at) WHERE state <> 'running'`. | Old runs are the least useful; the partial index keeps the scan off running runs. |
| Running runs | Never deleted, whatever their age. | A long run is not history. |
| Bare tasks | Tasks without a run (`POST /v1/tasks`) in `succeeded`, `failed` or `cancelled` older than `RUN_RETENTION` are deleted by the worker queue's sweep, in batches of `PRUNE_BATCH_SIZE`. Queued and assigned tasks stay. | They would otherwise grow without bound; the endpoint is restricted separately. |
| Idempotency keys | They go with the run row. A pruned run's key starts a new run. | A key only matters while a caller may still retry; retention is far longer than any retry. |

## Consequences

- `GET /v1/runs/{runId}` answers 404 for a pruned run. Dashboards and callers must not assume a finished run stays readable; poll within the retention.
- Supersedes the consequence "Runs are never pruned" of ADR-0003 and the consequence "Idempotency keys are never reclaimed while the run exists" of ADR-0004: runs, and with them keys, now live for `RUN_RETENTION` or the pipeline's `historyLimit` after they finish. Deleting a pipeline still deletes its runs and tasks at once.
- Only the leader prunes. Until leader election is enabled in the orchestrator the single replica prunes.
- When object storage holds payloads of pruned runs the pruner deletes those objects too.

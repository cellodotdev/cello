# CelloQueueWaitSlowBurn

Severity: warning. Group: `cello.slo`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md). Objective: [docs/slo.md](../slo.md).

## Meaning

The error budget of the queue wait objective (tasks are claimed within 300 s of being queued; target `alerts.slo.targets.queueWait`) is burning slow: the error ratio of the last 6 hours (`cello:slo_queue_wait:error_ratio_rate6h`) and of the last 30m (`cello:slo_queue_wait:error_ratio_rate30m`) are both more than 2 times the budget, `1 - target` (`alerts.thresholds.CelloQueueWaitSlowBurn`; `for: 15m`). A burn rate of 2 spends 0.28% of the 30 day error budget per hour: the whole budget in about 15 days. Both windows must agree, so the alert fires early and resolves as soon as the burn stops. The records are in the group `cello.slo.records`; `cello:slo_queue_wait:error_budget_remaining` shows what is left of the 30 day budget.

## Impact

Tasks wait for a worker: runs take longer end to end, and when the wait nears a stage's timeout the run fails.

## Diagnosis

1. `histogram_quantile(0.95, sum by (le, task_name) (rate(cello_task_queue_wait_seconds_bucket[6h])))`: which task name waits?
2. `cello_tasks{state="queued"}` and `cello_queue_oldest_queued_age_seconds` by `task_name` (`CelloQueueBacklog`, `CelloQueueOldestAge`).
3. `cello_workers_registered` and `cello_worker_replicas_desired`, `cello_worker_replicas_available`, `cello_worker_replicas_max`, `cello_worker_queued_tasks` by stage: are there workers, and is the autoscaler at its maximum (`CelloWorkerAutoscalerAtMax`)?
4. `GET /v1/queues` for a queue that is paused or limited (`maxParallel`, `rateLimit`): a paused or throttled queue waits by design.

## Remediation

- Too few workers: raise `worker.replicas.max` or `worker.capacity` of the stage, or add workers for an unmanaged stage (`CelloQueuedWithoutWorkers`).
- A queue that is paused or rate limited by its stage policy: wait for the pause, or change `maxParallel` and `rateLimit`; waiting there still counts against the objective.
- A burst larger than the workers can take: it burns the budget once; if it repeats, size the stage for it.
- Retune the target with `alerts.slo.targets.queueWait` only when the objective itself is wrong for your workloads (`docs/slo.md`).
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloQueueWaitSlowBurn`; to change how fast a burn must be before it fires, set `alerts.thresholds.CelloQueueWaitSlowBurn`.

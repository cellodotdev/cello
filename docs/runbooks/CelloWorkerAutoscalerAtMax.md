# CelloWorkerAutoscalerAtMax

Severity: warning. Group: `cello.workers`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

A stage's managed workers have been held at `worker.replicas.max` for 15 minutes while tasks are queued: `cello_worker_replicas_desired` equals `cello_worker_replicas_max` and `cello_worker_queued_tasks` is above 0 (`for: 15m`). The alert has no threshold.

## Impact

The stage cannot scale further, so its queue grows or drains slowly and runs that reach it take longer. Nothing is lost.

## Diagnosis

1. Run `cello_worker_queued_tasks{pipeline="<pipeline>",task_name="<stage>"}` and `cello_queue_oldest_queued_age_seconds{task_name="<stage>"}` to see how deep and how old the backlog is.
2. `kubectl get deployment -n <pipeline-namespace> <pipeline>-<stage>` shows whether every replica is available (`CelloWorkerDeploymentUnavailable` covers none).
3. Check `maxParallel` and `rateLimit` of the stage: a limit below `replicas.max × capacity` leaves workers idle by design.

## Remediation

- Raise `worker.replicas.max` or `worker.capacity` in the Pipeline if the cluster has room.
- If the backlog is a one-off burst, let it drain; the alert clears when the queue is empty or the count drops below the maximum.
- Opt a pipeline out with an `alerts.pipelines` entry (`disabled: [CelloWorkerAutoscalerAtMax]`).
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloWorkerAutoscalerAtMax`.

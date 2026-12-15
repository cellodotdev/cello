# CelloWorkerDeploymentUnavailable

Severity: warning. Group: `cello.workers`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

The autoscaler wants worker pods for a stage (`cello_worker_replicas_desired` above 0) and none has been available for 10 minutes (`cello_worker_replicas_available` is 0; `for: 10m`). The alert has no threshold.

## Impact

The stage's tasks stay queued, so the runs that reach the stage do not advance.

## Diagnosis

1. Run `cello_worker_replicas_desired{pipeline="<pipeline>",task_name="<stage>"}` and the `available` series to see which stage it is.
2. `kubectl get deployment -n <pipeline-namespace> <pipeline>-<stage>` and `kubectl describe deployment` show the Deployment's conditions; the name is shortened to 47 characters for long pipeline and stage names.
3. `kubectl get pods -n <pipeline-namespace> -l cello.dev/pipeline=<pipeline>,cello.dev/stage=<stage>` and `kubectl describe pod` name the cause: `ImagePullBackOff` (image, `imagePullSecrets`), `Pending` (resources, `nodeSelector`, `tolerations`) or `CrashLoopBackOff` (`kubectl logs`).
4. `kubectl get pipeline -n <pipeline-namespace> <pipeline> -o yaml` shows the stage's `worker` block; `kubectl logs deploy/<orchestrator>` shows `worker deployment name is taken` when another object holds the name.

## Remediation

- Fix the cause the pods name and apply the Pipeline; the Deployment rolls on the next reconcile.
- If a foreign Deployment holds the name, rename the stage or delete that Deployment.
- Opt a pipeline out with an `alerts.pipelines` entry (`disabled: [CelloWorkerDeploymentUnavailable]`).
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloWorkerDeploymentUnavailable`.

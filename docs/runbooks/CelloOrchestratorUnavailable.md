# CelloOrchestratorUnavailable

Severity: critical. Group: `cello.availability`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

No replica of the orchestrator Deployment (`deployment` label) has been available for 5 minutes (`kube_deployment_status_replicas_available` below 1; `for: 5m`). The alert has no threshold. Scaling the Deployment to zero fires it.

## Impact

No run starts or advances, no pipeline is recorded, workers cannot register or poll and the API is down. Queued work waits; running tasks that miss their worker timeout are retried or fail once the orchestrator returns.

## Diagnosis

1. Run `kube_deployment_status_replicas_available{namespace="<namespace>",deployment="<release>"}` and check that the series exists.
2. `kubectl -n <namespace> get deploy,pods` for the replica count and pod states.
3. `kubectl -n <namespace> describe pod <pod>` for events (image pull errors, failed scheduling, failed probes, a missing Secret `database.existingSecret`).
4. `kubectl -n <namespace> logs <pod> --previous` for the reason of a crash.
5. `kube_pod_status_ready{namespace="<namespace>"}`: a running pod that is not ready points to a failed `/readyz`; see `CelloOrchestratorNotReady`.

## Remediation

- A missing or wrong database Secret: create it or fix `database.existingSecret` and `database.secretKey`, then `helm upgrade`.
- An image that cannot be pulled: fix `image.repository`, `image.tag` or `imagePullSecrets`.
- A crash loop: fix the cause found in the previous logs (for example an invalid setting or an unreachable database).
- A deliberate scale to zero: silence the alert for the window, or list it in `alerts.disabled` for an environment that is switched off on purpose.
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloOrchestratorUnavailable`.

# CelloMetricsTargetDown

Severity: warning. Group: `cello.availability`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

Prometheus has failed to scrape the orchestrator's metrics port for 10 minutes, or no `up` series exists for it (`for: 10m`). The alert has no threshold.

## Impact

Every other cello alert reads metrics from that target and is blind until it returns. The orchestrator itself may be healthy.

## Diagnosis

1. Run `up{namespace="<namespace>"}`: 0 is a failing scrape, an empty result is a missing target.
2. The Prometheus targets page (`/targets`) shows the scrape error of the target.
3. `kubectl -n <namespace> get pods -o wide`: is the pod running and ready?
4. Check how Prometheus finds the target: a ServiceMonitor or PodMonitor in your setup, or scrape annotations. The chart ships neither.
5. Port-forward (`kubectl -n <namespace> port-forward deploy/<release> 8080:8080 8082:8082`) and `GET http://localhost:8082/metrics`: the metrics port must answer.

## Remediation

- A pod that is down: follow `CelloOrchestratorUnavailable`.
- A missing target: add or fix the ServiceMonitor, PodMonitor or scrape configuration so that it selects the pods and port 8082 (`metrics.port`), with `honor_labels: true`.
- A network policy that blocks Prometheus from port 8082: allow it. Keep the port cluster-internal.
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloMetricsTargetDown`.

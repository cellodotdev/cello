# CelloPipelineNotAccepted

Severity: warning. Group: `cello.runs`. Catalog: [docs/alerts/catalog.md](../alerts/catalog.md).

## Meaning

The orchestrator has rejected a pipeline's spec for 10 minutes: `cello_pipeline_accepted` is 0 (`for: 10m`). The alert has no threshold.

## Impact

The pipeline does not run until the spec is fixed. Pipelines that are accepted are not affected.

## Diagnosis

1. Run `cello_pipeline_accepted == 0`.
2. `kubectl get pipeline -n <pipeline-namespace> <pipeline> -o jsonpath='{.status.conditions[?(@.type=="Accepted")]}'` shows the `reason` (`InvalidSchedule`) and `message`.
3. Compare the spec's `schedule` with a valid cron expression (five fields, evaluated in UTC).

## Remediation

- Fix `spec.schedule` and apply the Pipeline; the gauge returns to 1 at the next reconcile.
- Delete the Pipeline if it is obsolete: its series is removed with it.
- Opt a pipeline out with an `alerts.pipelines` entry (`disabled: [CelloPipelineNotAccepted]`).
- To silence it for an environment, list it in `alerts.disabled`; to change its severity, set `alerts.severity.CelloPipelineNotAccepted`.

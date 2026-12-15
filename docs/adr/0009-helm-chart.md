# 0009. Ship a Helm chart

- Status: Accepted
- Date: 2026-12-06

## Context

Cello is deployed into customers' clusters, and each environment needs its own settings: image, database Secret, alert rules and their thresholds, notification routing. Kustomize bases consumed by remote reference give no versioned artifact and no typed values. Sibling projects (acie) deliver their workloads with a chart and wrapper values through Argo CD; alert rules and dashboards must reach each environment through the same kind of artifact.

## Decision

| Area | Decision | Rationale |
| --- | --- | --- |
| Packaging | A Helm chart at `charts/cello`, published as OCI to `oci://ghcr.io/cellodotdev/charts/cello`, is the single source of deployment manifests. Rejected: kustomize bases consumed by remote reference. | A remote kustomize base has no versioned artifact and no values. |
| Reasons | Environments tune the deployment through values files. | acie delivers its workloads with a chart and wrapper values through Argo CD; alert rules and dashboards reach each environment through the same artifact with per-environment values. |
| Supersedes | The "Manifests" row of [ADR-0001](0001-bootstrap-stack.md). | |
| Stays kustomize | The dev environment (`deploy/k8s/postgres`, `rustfs`, `observability`, `examples`, `dev`); `deploy/k8s/crds` as controller-gen output (envtest and the conformance image read it; the chart carries a copy). | The dev environment is never shipped. |
| Validation | CI runs `helm lint`, `helm template` and schema validation of the rendered output (kubeconform) on every change. | Helm, kubeconform, yq and promtool are pinned tools in `.mise.toml`, not Go imports. |

## Consequences

- Values are an operator contract guarded by `values.schema.json`.
- Chart `version` and `appVersion` are bumped with releases.
- Changes to the orchestrator's RBAC reach the chart through `make generate`.

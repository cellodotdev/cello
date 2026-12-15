# Version compatibility policy

What is versioned, where each version is recorded, and what a release may break. Release steps are in [`ENGINEERING.md`](ENGINEERING.md) §7; each release publishes upgrade notes from [`upgrade-notes/TEMPLATE.md`](upgrade-notes/TEMPLATE.md).

## Matrix

| Component | Version scheme | Current | Recorded in | Rule |
| --- | --- | --- | --- | --- |
| Orchestrator | `vX.Y.Z` git tag | 0.3.0 | the git tag, `charts/cello/Chart.yaml` `appVersion`, the image tag `ghcr.io/cellodotdev/cello-orchestrator:X.Y.Z` | Pre-1.0 semver, see below. |
| Helm chart | always equals the orchestrator version | 0.3.0 | `Chart.yaml` `version`, the OCI tag of `oci://ghcr.io/cellodotdev/charts/cello` | Value removals follow the deprecation window. |
| Worker protocol | `1.0`, `1.1` (both served) | 1.1 | [`protocol/worker-v1.md`](protocol/worker-v1.md) "Versions and compatibility", the `protocolVersion` of the register response | Additive within v1.x. |
| Orchestrator API | path prefix `/v1` | v1 | [`protocol/orchestrator-v1.openapi.yaml`](protocol/orchestrator-v1.openapi.yaml), whose `info.version` is the release | Additive within `/v1`. |
| Go SDK | `cello-sdk-go` `vX.Y.Z` | v0.4.0 | its tags, its README compatibility table and `cello.version`; this repo pins it in `go.mod` | Each SDK states the orchestrator versions it passes conformance against. |
| TypeScript SDK | `@cellodotdev/cello-sdk` | 0.3.0 | the package version, its README compatibility table and `cello.version`; this repo pins it in `examples/workers/hello-ts/package.json` | As the Go SDK. |
| CRD | `cello.dev/v1alpha1` | v1alpha1 | `api/v1alpha1/groupversion_info.go`, the CRD's `spec.versions` | See "CRD". |
| Kubernetes | minor versions | supported 1.35 to 1.37, tested 1.37 | `ENVTEST_K8S_VERSION` in the `Makefile`, the kubeconform `-kubernetes-version` in `scripts/chart-test.sh`, kubectl in `.mise.toml` | The newest three minors at release time. |
| Postgres | major versions | 17 and 18, minimum 17 | [ADR-0015](adr/0015-supported-postgres-versions.md), the `integration` matrix of `.github/workflows/ci.yml` | Raising the minimum is announced one minor release ahead. |

## Rules

**Protocol and API.** Changes within v1.x are additive (new optional request fields, new response fields, new routes, new feature names); the exact rules are in the "Versions and compatibility" section of `protocol/worker-v1.md`. A breaking change needs `/v2`, and `/v1` stays served for the deprecation window.

**CRD.**

- Adding optional fields is not breaking.
- While the group is at `v1alpha1`, a breaking change (removing or renaming a field, or tightening the validation of an existing one) ships only in a minor release. It is listed under "Breaking changes" in that release's upgrade notes together with the manifest edit it requires, and it is preceded by a "Deprecations" entry in at least one earlier release.
- The group moves to `v1beta1` before 1.0.0 or before the first production install, whichever comes first.
- From then on a breaking change needs a new version served next to the old one for the deprecation window, with a conversion webhook if the schemas differ.

**Deprecation window.** A deprecated item (chart value, environment variable, API or CRD field, protocol feature) is removed no earlier than 2 minor releases and 90 days after the release that deprecated it, whichever is later. Deprecations and removals are listed in the upgrade notes.

**Kubernetes.** Cello supports the newest three minor versions at release time. Dropping one is announced in the upgrade notes.

**Postgres.** Raising the minimum is announced one minor release ahead.

**Pre-1.0 semver.** A minor release may break, but only with upgrade notes; a patch release contains fixes only.

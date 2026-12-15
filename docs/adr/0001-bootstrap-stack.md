# 0001. Bootstrap stack

- Status: Accepted; the "Manifests" decision is superseded by [0009](0009-helm-chart.md)
- Date: 2026-12-02

## Context

Cello is an orchestrator deployed into customers' Kubernetes clusters. It needs a reproducible one-command development environment and a small, enforceable set of conventions before product code grows.

## Decision

| Area | Decision | Rationale |
| --- | --- | --- |
| Go layout | One root Go module `github.com/cellodotdev/cello` (`api/`, `cmd/`, `internal/`, `migrations/`) | One PR can change types, controller, SQL and manifests together; no nested modules. |
| Toolchain | mise with exact pins in `.mise.toml` | Reproducible versions across macOS, Linux and CI; Docker is the only manual prerequisite. |
| Dev loop | kind cluster `cello` + the shared `kind-registry` + Tilt | One command brings up the full in-cluster stack; the registry lets Tilt push images instead of `kind load`, and sibling projects share one registry. |
| Manifests | Plain kustomize, no Helm | Loki/Grafana Helm charts moved to a community repo with frequent breaking majors; plain manifests are stable and readable. Superseded by ADR-0009. |
| Pipeline definitions | CRDs (`cello.dev/v1alpha1`, `Pipeline`) reconciled with controller-runtime; run state in Postgres | Definitions are declarative and fit GitOps; high-churn run state does not belong in etcd. |
| Durable queue | Postgres only (`FOR UPDATE SKIP LOCKED` + `LISTEN/NOTIFY`); no NATS or Redis | Keeps one stateful dependency in customer clusters. |
| Large payloads | RustFS (S3-compatible) with the claim-check pattern | MinIO community edition is archived: no images, no patches. Stages pass references, not blobs. |
| Go dependencies | stdlib + pgx/v5 + goose/v3 + controller-runtime, client-go, apimachinery, logr, enforced by depguard | Keeps the dependency surface small and auditable. |
| Log shipper | Grafana Alloy | Promtail is end-of-life. |
| Dashboard | Vite + React as a host process, not in the cluster | Fastest HMR. |
| Sample workers | One Go and one TypeScript worker | Tasks are written in many languages; two samples exercise both build paths (Docker multi-stage Go, Node type stripping). |

## Consequences

- Adding a Go dependency requires an ADR and a depguard allowlist change in all three rules.
- Changing `api/` types or kubebuilder markers requires `make generate`; CI fails on stale generated files.
- Images and tool versions are bumped deliberately in `.mise.toml`, manifests and the Makefile (`GOOSE_VERSION`, `ENVTEST_VERSION` equal to `go.mod`).
- Controller tests need envtest binaries, downloaded by `make test`.

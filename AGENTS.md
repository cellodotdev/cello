# AGENTS.md

Single source of agent rules for this repo. Humans: see `README.md` and `docs/ENGINEERING.md`.

## Project

Cello is a Go orchestrator, deployed into customers' Kubernetes clusters, that runs durable multi-stage pipelines (fan-out/fan-in, agentic and plain data stages) with tasks written in many languages.
Pipelines are `Pipeline` custom resources (`cello.dev/v1alpha1`) reconciled by the orchestrator; run state lives in Postgres.
Docs: [`docs/ENGINEERING.md`](docs/ENGINEERING.md), [`docs/adr/`](docs/adr/).

## Repo map

```
api/                 CRD Go types (api/v1alpha1) and generated deepcopy
cmd/orchestrator/    Binary entry point; only calls internal/app
internal/            app (composition root), audit (audit records + GET /v1/audit), health, pipelines (controller + store + run engine + HTTP), workers (worker registry, task queue, protocol HTTP), platform (config, database, httpx)
migrations/          Embedded goose SQL migrations
conformance/         Protocol conformance runner, Go conformance worker (on the Go SDK) and negative fixtures
examples/workers/    Sample stage workers (hello-go, hello-ts, email, product-discovery) built on the Go SDK (github.com/cellodotdev/cello-sdk-go) and the TypeScript SDK (`@cellodotdev/cello-sdk`)
examples/deploy/     Example Helm values per environment and an Argo CD Application (the integration guide embeds the Application)
web/dashboard/       Vite + React + TypeScript dashboard
charts/              Helm chart (charts/cello): the deployment source
deploy/              kind cluster config, dev kustomize manifests (deploy/k8s), dev Dockerfile
docker/              Production Dockerfiles
scripts/             bootstrap.sh, doctor.sh, cluster-up.sh, chart-test.sh, chart-kind-test.sh, release-check.sh, alerts-render.sh, alerts-test.sh, alerts-kind-test.sh, check-runbooks.sh, dev-alert-rules.sh, dev-dashboards.sh, upgrade-rehearsal.sh, restore-rehearsal.sh
docs/                ENGINEERING.md, integration.md (install guide), compatibility.md, upgrade-notes/, postgres-roles.sql, observability.md, adr/, alerts/, runbooks/, protocol/ (worker protocol spec + OpenAPI)
Tiltfile             One-command dev environment (kind + Tilt)
```

## Commands

`make bootstrap | dev | dev-down | check | fmt | generate | test | lint | test-integration | test-e2e | db-explain | test-load | test-soak | upgrade-rehearsal | restore-rehearsal | migrate-new name=<snake_case> | migrate-up | migrate-status | psql | chart-test | chart-test-kind | alerts-test | alerts-test-kind | runbooks-check | actionlint | release-check version=<semver> | argocd-test | argocd-test-kind | conformance | conformance-negative | protocol-lint | protocol-dist version=<semver> | cluster-down`

Run `make check` before declaring work done; it must pass.

## Hard guardrails

MUST / NEVER. Violations are bugs.

- **Go dependencies:** stdlib-first. The only third-party Go imports allowed are listed in `.golangci.yml` depguard rules (`dependency-allowlist`, `only-app-wires-modules`, `platform-is-leaf`; each repeats the list, keep them in sync). Adding one requires an ADR in `docs/adr/` and updating all three rules in the same PR.
- **Backend boundaries:** `cmd → app → modules → platform`. `cmd/` only calls `internal/app`. `internal/app` is the only package that wires modules. Domain modules (`internal/<module>`) NEVER import another module's unexported internals and talk through small interfaces declared by the consumer. `internal/platform` holds infrastructure only and imports no module (lint-enforced). NEVER create packages named `util`, `common`, `helpers`, `shared`, `misc`.
- **Generated files** (`api/v1alpha1/zz_generated.deepcopy.go`, `deploy/k8s/crds/*`, `charts/cello/files/crds/*`, `charts/cello/files/role.yaml`, `go.sum`, `pnpm-lock.yaml`) are changed only by their tools. After editing `api/` or kubebuilder markers, run `make generate` and commit the output.
- **API types:** `api/v1alpha1` uses package-level scheme variables (`GroupVersion`, `SchemeBuilder`, `AddToScheme`); this is the accepted exception to "no package-level mutable state".
- **Database:** schema changes only via `make migrate-new`. NEVER edit a migration after it merged to `main`. No ORM.
- **Kubernetes:** the Helm chart `charts/cello` is the deployment source (ADR-0009); `deploy/k8s` is kustomize for the dev environment only. Pin image tags (never `latest`). Dev secrets live only under `deploy/k8s/**` and are marked `# DEV ONLY`. NEVER commit real credentials or `.env` files.
- **Web dependencies:** add only with `pnpm add -E` (exact versions) and justify in the PR description.

## Readability & change hygiene

- Small PRs, one concern each.
- Functions do one thing; early returns; no nested ternaries.
- Names describe the domain (`pipeline`, `stage`, `run`), not mechanics.
- Comments explain why, not what.
- Delete dead code; never comment it out.
- No TODOs without an issue link.
- Update `docs/ENGINEERING.md` / `README.md` when commands, ports, or layout change.
- Record architectural decisions as ADRs in `docs/adr/` (copy `0000-template.md`).

## Conventions quick reference

- **Go:** `context.Context` first parameter; wrap errors `fmt.Errorf("pkg: op: %w", err)` and check with `errors.Is/As`; `log/slog` only (no `fmt.Println`, no `log`); no package-level mutable state (except the scheme variables above); constructor injection; table-driven tests with stdlib `testing`/`httptest`.
- **Web:** function components; TypeScript strict; no `any` (use `unknown` + narrowing); co-located `*.test.tsx`; Testing Library queries by role/text; Vitest imports (`describe/it/expect/vi`) are explicit, no globals.

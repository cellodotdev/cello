# Cello

Cello is a durable pipeline orchestrator for Kubernetes. You describe a multi-stage pipeline as a `Pipeline` custom resource, write each stage as an ordinary worker in the language you like, and Cello runs it: on a cron schedule or on demand through an API, fanning work out across worker pods, retrying what fails, and keeping every run's state in Postgres so that nothing is lost when a pod, the orchestrator or the database restarts.

A stage can be a plain function (fetch, transform, send) or an agent that calls a model; to Cello it is a task handler with a timeout, a retry policy and, if the provider throttles you, a rate limit it can pause on.

> **Status: pre-1.0.** The API is `/v1`, the worker protocol is v1.1, and the CRD is `cello.dev/v1alpha1`. A minor release may break, with [upgrade notes](docs/upgrade-notes); [`docs/compatibility.md`](docs/compatibility.md) says what is versioned and what each release may change.

## Why Cello

A cello anchors the bass line of an orchestra and bridges the high strings and the low basses. Cello does the same between your application and the sequenced work behind it.

- You want pipelines declared in Git like the rest of your manifests, not a separate workflow engine with its own definition format and state.
- Your work is a mix of boring functions and agentic steps that are slow, flaky and rate limited, and you want retries, timeouts and backpressure without writing them again in every service.
- Stages are written in different languages and owned by different teams; the only thing they share is an HTTP protocol.
- It must survive restarts and rollouts without dropping or doubling a run.

## Features

**Pipelines**

- Declarative `Pipeline` resources: stages that run in order, each completing durably before the next starts. Reconciled by the orchestrator, reported through status conditions (`Accepted`, `WorkersReady`), and friendly to Argo CD.
- Triggers: a cron `schedule` (UTC, with `concurrencyPolicy` `Forbid` or `Allow`, `suspend`), or `POST /v1/pipelines/{namespace}/{name}/runs` with an input document and an optional `Idempotency-Key`.
- Fan-out and fan-in: `fanOut: PerItem` splits the previous stage's output into tasks of `batchSize` items, `maxParallel` bounds how many run at once, and the outputs are combined for the next stage.
- Per-stage policy: `retry` with fixed or exponential backoff, per-delivery `timeout`, `runTimeout` for the whole run, `failurePolicy: Continue` with `maxFailedPercent` to tolerate partial failure, and `rateLimit` with a worker-triggered `pause` for provider throttling.
- Run control: cancel a run, retry a failed run from the stage that failed, `historyLimit` and `RUN_RETENTION` for pruning, and a full event history per run.
- Large payloads travel by reference through S3-compatible object storage, so a fan-out of thousands of items does not hit the HTTP body cap.

**Workers**

- Any language: workers speak a small HTTP and JSON protocol ([`docs/protocol/worker-v1.md`](docs/protocol/worker-v1.md)) and only make outbound calls. Go and TypeScript SDKs exist; a conformance suite checks any implementation.
- Managed workers: add a `worker` block to a stage and the orchestrator runs it, as a Deployment whose replicas follow queue depth between `min` and `max` (including scale to zero), or as one single-task Job per task. Pods run hardened by default.
- At-least-once delivery with heartbeats, worker expiry, graceful drain on shutdown and a per-task attempt count.

**Operations**

- High availability: replicas elect a leader for the run engine, the API serves on every replica, rollouts drain held polls and in-flight results, and the orchestrator rides out Postgres restarts.
- Observability: Prometheus metrics, JSON logs with run, stage and task correlation, OpenTelemetry traces from trigger to task, Grafana dashboards, and alert rules with a runbook each ([`docs/observability.md`](docs/observability.md), [`docs/alerts/catalog.md`](docs/alerts/catalog.md)).
- Service level objectives for schedule delay, queue wait and run success, with burn rate alerts ([`docs/slo.md`](docs/slo.md)).
- An operator dashboard (React) for pipelines, runs, queues and workers.
- Measured behavior: query plans at about a million tasks, load and soak harnesses ([`docs/performance.md`](docs/performance.md)).

**Security**

- Every API and worker call carries a Kubernetes ServiceAccount token with the `cello` audience, validated with TokenReview. No keys to store ([ADR-0014](docs/adr/0014-authentication-and-authorization.md)).
- Namespace isolation: a ServiceAccount sees and acts in its own namespace; cross-namespace and payload access are explicit grants ([ADR-0016](docs/adr/0016-payload-exposure.md)).
- An append-only audit trail of who started, cancelled and retried runs and who registered workers (`GET /v1/audit`, [ADR-0017](docs/adr/0017-audit-records.md)).
- Hardened pods, a rendered NetworkPolicy, no payloads in logs, metrics or traces, per-caller rate limit on run triggers, and Trivy, `govulncheck` and `pnpm audit` in CI.
- Release images and the chart are signed with cosign and carry an SBOM ([`docs/integration.md`](docs/integration.md), "Verify release artifacts").

## How it works

```mermaid
flowchart LR
  git[kubectl / GitOps] -->|Pipeline resources| k8s[Kubernetes API]
  app[your app, dashboard, curl] -->|"/v1 API"| orch[orchestrator]
  orch -->|watch Pipelines, report status, run worker pods| k8s
  orch --> pg[(Postgres: runs, tasks, queues)]
  orch -.->|large payloads| s3[(object storage)]
  workers[stage workers] -->|register, poll, heartbeat, report results| orch
  k8s --> workers
```

- **Pipeline**: the definition, a Kubernetes resource in your repository. The orchestrator records it in Postgres and reports whether it accepted it.
- **Run**: one execution of a pipeline, started by the schedule or the API with an input.
- **Stage**: one step. Its name is the task name its workers handle. A stage becomes one task, or many with fan-out.
- **Task**: one unit of work with an input and an output, held in a Postgres-backed queue. Workers claim tasks by polling the orchestrator, so workers never accept inbound connections and the orchestrator never needs to know their addresses.
- **Worker**: a process that registers the task names it handles, heartbeats, claims tasks, and reports `succeeded`, `failed` or `retry`. A worker that goes silent loses its tasks, which return to the queue.

The run engine (a single leader at a time) advances each run: when every task of a stage has succeeded it queues the next stage, applying retry, timeout and failure policy on the way. All state is in Postgres, so a restarted orchestrator continues where the last one stopped.

### A pipeline

```yaml
apiVersion: cello.dev/v1alpha1
kind: Pipeline
metadata:
  name: product-discovery
  namespace: shop
spec:
  schedule: "*/15 * * * *"        # UTC; omit it and start runs through the API
  concurrencyPolicy: Forbid
  runTimeout: 1h
  stages:
    - name: fetch-products
      image: ghcr.io/acme/discovery-worker:1.4.0
      command: ["/worker", "fetch-products"]
      timeout: 2m
      retry:
        maxAttempts: 3
        backoff: {type: Exponential, initial: 10s, max: 5m}
      worker:
        replicas: {min: 1, max: 1}
    - name: extract-prices
      image: ghcr.io/acme/discovery-worker:1.4.0
      command: ["/worker", "extract-prices"]
      fanOut: PerItem             # one task per 10 products
      batchSize: 10
      maxParallel: 20
      failurePolicy: Continue     # tolerate a few bad batches
      maxFailedPercent: 5
      rateLimit:
        max: 60
        period: 1m
        pause: {initial: 30s, max: 10m}
      worker:
        replicas: {min: 0, max: 10}   # scales to zero between runs
        capacity: 2
```

### A worker

```go
package main

import (
	"context"
	"os"

	"github.com/cellodotdev/cello-sdk-go/worker"
)

func main() {
	os.Exit(worker.Main(worker.Options{Capacity: 2}, func(w *worker.Worker) {
		w.Handle("extract-prices", func(ctx context.Context, t worker.Task) (any, error) {
			// t.Input is the batch; return the output for the next stage.
			return map[string]any{"attempt": t.Attempt}, nil
		})
	}))
}
```

Delivery is at-least-once, so handlers must be idempotent. Never put task data into an error message: error text is stored with the run and shown to everyone who can read it. Complete samples: [`examples/workers/`](examples/workers) (Go and TypeScript, including a single-task Job worker and a scheduled multi-stage pipeline).

## Installation

Requirements: Kubernetes 1.35 to 1.37, Postgres 17 or 18, and optionally an S3-compatible bucket for payloads larger than 1 MiB. The orchestrator is one image and one Helm chart:

```sh
helm install cello oci://ghcr.io/cellodotdev/charts/cello --version <version> -n cello --create-namespace -f values.yaml
```

The integration guide covers prerequisites, secrets, the database, installing with Helm or Argo CD, per-environment values and trying the chart on kind: [`docs/integration.md`](docs/integration.md). Example values and an Argo CD Application are in [`examples/deploy/`](examples/deploy). Versions and compatibility: [`docs/compatibility.md`](docs/compatibility.md). Upgrading: [`docs/upgrade-notes/`](docs/upgrade-notes).

## Using the API

Callers send a ServiceAccount token (`kubectl create token <sa> --audience cello`). The reference is [`docs/protocol/orchestrator-v1.openapi.yaml`](docs/protocol/orchestrator-v1.openapi.yaml); the local development section below has a runnable example.

| Route | Purpose |
|---|---|
| `GET /v1/pipelines`, `GET /v1/pipelines/{namespace}/{name}` | pipelines, their schedule and latest runs |
| `POST /v1/pipelines/{namespace}/{name}/runs` | start a run with an input |
| `GET /v1/runs`, `GET /v1/runs/{runId}` (`/tasks`, `/events`) | list runs (filtered, paginated), one run, its tasks and event history |
| `POST /v1/runs/{runId}/cancel`, `.../retry` | cancel a run, retry a failed one from its failed stage |
| `GET /v1/queues`, `GET /v1/workers` | open work per task name and the registered workers |
| `GET /v1/audit` | audit records of mutating calls |

## Project layout

| Path | Contents |
|---|---|
| `cmd/orchestrator`, `internal/` | the Go orchestrator: pipeline controller, run engine, worker registry and task queue, audit, HTTP and platform packages |
| `api/v1alpha1` | the `Pipeline` custom resource types |
| `charts/cello` | the Helm chart, the deployment source |
| `migrations/` | embedded SQL migrations |
| `docs/` | engineering guide, ADRs, protocol specs, runbooks, SLOs, upgrade notes |
| `conformance/`, `examples/workers/` | the protocol conformance suite and sample workers |
| `web/dashboard` | the operator dashboard |
| `deploy/`, `Tiltfile` | the kind and Tilt development environment |

Architecture and conventions: [`docs/ENGINEERING.md`](docs/ENGINEERING.md) and the decision records in [`docs/adr/`](docs/adr). Changes go through small pull requests that pass `make check`; agent and contributor rules are in [`AGENTS.md`](AGENTS.md).

## Local development

A kind cluster runs everything: the orchestrator, Postgres, RustFS and the observability stack (Prometheus, Loki, Alloy, Grafana). Tilt gives a live-dev loop. The Vite dashboard runs on the host. The orchestrator is rendered from the Helm chart (`charts/cello` with `deploy/k8s/dev/orchestrator-values.yaml`), like in a consumer install.

Prerequisites: Docker with at least 8 GiB memory, and [mise](https://mise.jdx.dev) (`brew install mise`).

```sh
make bootstrap   # install pinned tools, create the cluster, deploy everything once
make dev         # Tilt live-dev loop, UI at http://localhost:10352
```

The API needs a Kubernetes ServiceAccount token whose audience is `cello` ([ADR-0014](docs/adr/0014-authentication-and-authorization.md)); the dashboard gets one from Tilt. Mint one for `curl`; `developer` may act in every namespace in dev, `default` only in `cello-dev`:

```sh
TOKEN=$(kubectl --context kind-cello -n cello-dev create token developer --audience cello)
```

Check the sample pipeline: `kubectl --context kind-cello -n cello-dev get pl hello`, `curl -H "Authorization: Bearer $TOKEN" localhost:38080/v1/pipelines`, or open the dashboard at <http://localhost:35173>. The scheduled `product-discovery` pipeline runs every 3 minutes: `curl -H "Authorization: Bearer $TOKEN" localhost:38080/v1/runs` or open the dashboard's Runs page.

Start a run through the API with the `customer-email` sample (use the returned `id` to poll the outcome; a template other than `welcome` or `receipt` fails the run at its first stage):

```sh
curl -X POST localhost:38080/v1/pipelines/cello-dev/customer-email/runs -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -d '{"input":{"template":"welcome","email":"ada@example.com"}}'
curl -H "Authorization: Bearer $TOKEN" localhost:38080/v1/runs/<id>
```

API reference: [`docs/protocol/orchestrator-v1.openapi.yaml`](docs/protocol/orchestrator-v1.openapi.yaml).

### Ports

| Service | Host | In-cluster |
|---|---|---|
| orchestrator HTTP | 38080 | `orchestrator.cello.svc:8080` |
| orchestrator HTTP (`make test-e2e` cluster) | 38180 | `orchestrator.cello.svc:8080` |
| orchestrator metrics | 38082 | `orchestrator.cello.svc:8082` |
| postgres | 35432 | `postgres.cello.svc:5432` |
| rustfs S3 / console | 39000 / 39001 | `rustfs.cello.svc:9000` / `:9001` |
| prometheus | 39090 | — |
| alertmanager | 39093 | — |
| loki | 33100 | — |
| tempo | 33200 | — |
| grafana | 33000 | — |
| dashboard (Vite) | 35173 | — |
| Tilt UI | 10352 | — |
| registry | 127.0.0.1:5001 | shared with other projects |

Dev credentials (DEV ONLY): Postgres user/password/database `cello`/`cello`/`cello`; RustFS access key `cello-dev`, secret `cello-dev-secret`, bucket `cello-payloads`.

### Commands

| Command | Effect |
|---|---|
| `make bootstrap` | install tools, create cluster, deploy once |
| `make doctor` | check the local environment |
| `make cluster-up` / `make cluster-down` | create / delete the registry-backed kind cluster (down deletes volumes) |
| `make deploy` | one-shot build and deploy (`tilt ci`) |
| `make dev` / `make dev-down` | Tilt live-dev loop / stop it (volumes kept) |
| `make check` | lint, test, build, dashboard and worker checks |
| `make generate` | regenerate deepcopy code, CRDs and RBAC (commit the output) |
| `make lint` / `make test` / `make build` / `make fmt` | individual checks (`make test` downloads envtest binaries on first run) |
| `make test-integration` | Postgres tests against the running dev database |
| `make chart-test` | lint the Helm chart, validate what it renders |
| `make alerts-test` | check and unit test (promtool) the alert rules the chart renders |
| `make runbooks-check` | check that every rendered alert has a complete runbook in `docs/runbooks` |
| `make actionlint` | lint the GitHub workflows |
| `make release-check version=<semver>` | check the chart version and the upgrade notes before tagging `v<semver>` |
| `make argocd-test` | check the Argo CD health customization against sample Pipelines (needs the `argocd` CLI from mise) |
| `make argocd-test-kind` | sync the chart with Argo CD on a throwaway kind cluster (needs Docker and the branch pushed) |
| `make chart-test-kind` | install the chart on a throwaway kind cluster against Postgres 17 and check the migration hook (needs Docker) |
| `make alerts-test-kind` | apply the rendered monitoring objects to a throwaway kind cluster (needs Docker) |
| `make conformance` / `make conformance-negative` | run the protocol conformance suite against the SDK-based conformance workers / check that it fails each fault fixture (needs Docker) |
| `make web-check` / `make workers-check` | dashboard lint, test, build / TypeScript sample workers typecheck |
| `make protocol-lint` / `make protocol-dist version=<semver>` | lint the OpenAPI files / collect the protocol files of a release in `.build/protocol` |
| `make migrate-new name=<name>` | new migration |
| `make migrate-up` / `migrate-down` / `migrate-status` | run migrations on the dev database |
| `make psql` | psql in the dev Postgres |

### Troubleshooting

- `tilt` resolves to the Ruby gem: run `mise install` and put mise ahead of rbenv in `PATH` (`make doctor` checks). The Makefile already prefers mise tools.
- Port in use: another process holds one of the host ports above; stop it or `lsof -i :<port>`.
- Reset everything: `make cluster-down && make bootstrap`.

## License

Licensed under the [Apache License 2.0](LICENSE). Copyright 2026 The Cello Authors.

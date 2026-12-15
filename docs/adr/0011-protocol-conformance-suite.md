# 0011. Protocol conformance suite

- Status: Accepted
- Date: 2026-12-06

## Context

The worker protocol ([ADR-0002](0002-worker-protocol.md), `docs/protocol/worker-v1.md`) is language-neutral and
workers are written in many languages. The contract tests ([ADR-0010](0010-openapi-contract-tests.md)) prove that the
orchestrator matches the OpenAPI files; nothing proves that a worker implementation behaves as the spec requires:
registering again after a lost session, heartbeating in time, draining on SIGTERM, honouring the stop list. An author of
a worker in another repository needs a check they can run without building the orchestrator.

## Decision

- **Black-box runner image.** `conformance/` is a Go program shipped as an image (`cello-conformance`). It never imports
  `internal/`: it starts the released orchestrator image, Postgres and a control plane on a Docker network, starts the
  worker image under test on the same network and drives scenarios through the orchestrator API. The orchestrator image
  runs unmodified.
- **envtest control plane inside the runner image.** The orchestrator needs a Kubernetes API for its `Pipeline`
  resources (`ctrl.GetConfig` fails without one). The runner starts kube-apiserver and etcd from envtest, binds the API
  server on `0.0.0.0:6443`, writes a kubeconfig that points at the runner's network alias `conformance` and creates the
  pipelines the scenarios trigger. This needs no cluster on the host, unlike kind, and no Kubernetes-less mode in the
  orchestrator, which would add a production code path that only the suite uses.
- **Fault proxy.** The worker reaches the orchestrator through a reverse proxy in the runner (`http://conformance:8080`).
  A scenario can make the proxy fail the next requests of one route, or drop the answer of the poll that assigned a task,
  to exercise the retry and redelivery rules. Assertions bypass the proxy.
- **Handler-set contract.** An image under test starts a long-running, capacity 1 worker that handles five task names
  (`echo`, `fail`, `fatal`, `flaky`, `sleep`) with fixed behaviour, reads `CELLO_ORCHESTRATOR_URL`, and exits 0 after a
  SIGTERM drain. The contract is part of `worker-v1.md`.
- **Docker CLI over the socket.** The runner starts and stops containers with the `docker` CLI against the mounted
  Docker socket, so it needs no Docker SDK dependency. It attaches itself to the network it creates.
- **Negative fixtures.** The Go conformance worker breaks one rule on purpose when `CONFORMANCE_FAULT` is set.
  `make conformance-negative` requires each fault to fail exactly the scenario that guards its rule, which keeps the
  scenarios from passing vacuously.
- **Reference clients are the proof.** `make conformance` runs the suite against the Go and TypeScript reference
  clients in this repository. The SDK repositories adopt the suite when they ship releases: `cello-sdk-go` and `cello-sdk-ts` run it in CI against the version in their `cello.version`. Since [ADR-0012](0012-worker-sdks-in-examples.md) the conformance workers here are built on the SDKs.

## Consequences

- A worker author runs one `docker run` command against a released orchestrator and gets one `PASS` or `FAIL` line per
  rule.
- The suite needs Docker with access to the socket and takes minutes, so it is a CI job and a make target, not part of
  `make check`.
- Scenario windows are tuned to the shortened orchestrator timings the runner sets (heartbeat 1 s, worker timeout 4 s);
  changing a protocol timing means revisiting them.
- The runner image carries the envtest binaries; `ENVTEST_VERSION` and `ENVTEST_K8S_VERSION` in
  `docker/conformance.Dockerfile` are kept equal to the Makefile.
- Adding a protocol rule means adding a scenario and, where a worker can break it, a fault.

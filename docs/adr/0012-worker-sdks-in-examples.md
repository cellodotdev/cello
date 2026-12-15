# 0012. Worker SDKs in the examples

- Status: Accepted
- Date: 2026-12-07

## Context

The examples carried hand-written protocol clients (`examples/workers/worker` in Go, `hello-ts/src/worker.ts` in TypeScript). They were unversioned and untested outside this repo, yet the examples are what users copy when they write a worker. The Go and TypeScript SDKs now exist as released, versioned packages.

## Decision

The examples and the conformance workers use the Go SDK `github.com/cellodotdev/cello-sdk-go` and the TypeScript SDK `@cellodotdev/cello-sdk`, pinned exactly. The Go SDK lives in the root `go.mod`; its core module imports only the standard library. It is allowed in all three depguard rules (`dependency-allowlist`, `only-app-wires-modules`, `platform-is-leaf`). The hand-written clients are deleted.

## Consequences

- Both SDKs are public: the Go module comes from the Go module proxy and the TypeScript package from npmjs.org, so builds, CI and the worker images need no token.
- The orchestrator and conformance runner images do not depend on the SDK: they drop `go mod download` (which fetches every requirement) and rely on `go build` loading only the modules it imports.
- A protocol change now ships through an SDK release before the examples can use it.

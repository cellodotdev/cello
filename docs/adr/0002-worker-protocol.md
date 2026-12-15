# 0002. Worker protocol

- Status: Accepted
- Date: 2026-12-04

## Context

Tasks are written in many languages. Workers must tell the controller (the orchestrator) that they are ready and which tasks they handle, and the controller must track which workers are available and assign each task to one. Both long-running workers and one-shot workers (Kubernetes Jobs) exist. The spec is [`docs/protocol/worker-v1.md`](../protocol/worker-v1.md); the OpenAPI document is [`docs/protocol/worker-v1.openapi.yaml`](../protocol/worker-v1.openapi.yaml).

## Decision

| Area | Decision | Rationale |
| --- | --- | --- |
| Transport | HTTP/1.1 + JSON | No new Go dependency; any language implements it with a stock HTTP client. |
| Delivery | Workers long-poll the controller; tasks are claimed on poll | Workers need no inbound port, so they work behind any network policy. |
| Registry and queue | Postgres: `FOR UPDATE SKIP LOCKED` + `LISTEN/NOTIFY` (ADR-0001) | One stateful dependency; safe with several orchestrator replicas. |
| Liveness | Heartbeat with active-task reconciliation | Detects dead workers and poll responses that never arrived. |
| Delivery guarantee | At-least-once, `MaxAttempts` 3 for released tasks | Crashes must not lose tasks; handlers are idempotent. |
| Lifecycles | `long-running` and `single-task` | One protocol serves Deployments and Jobs. |
| Authentication | None yet | The orchestrator API has none today; revisit with the API as a whole. (superseded by [ADR-0014](0014-authentication-and-authorization.md)) |
| Clients | Reference clients in `examples/workers`, no published SDK (since superseded by [cello-sdk-go](https://github.com/cellodotdev/cello-sdk-go) and [cello-sdk-ts](https://github.com/cellodotdev/cello-sdk-ts), which the examples use since [ADR-0012](0012-worker-sdks-in-examples.md)) | The protocol is small enough to implement directly. |

## Consequences

- Handlers must be idempotent.
- Worker registrations are sessions, not identities: a restarted process gets a new id.
- `Stage` is not yet linked to task names; tasks enter only through `POST /v1/tasks` until the run engine exists (superseded by ADR-0003).
- Handler failures are terminal; retry policy belongs to the future run engine (superseded by ADR-0005).

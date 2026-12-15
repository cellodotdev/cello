# 0004. API-triggered runs

- Status: Accepted
- Date: 2026-12-05

## Context

Runs started only from a cron schedule and the first stage always received `null`. An external caller (for example an API service sending an email through a template-then-send pipeline) must be able to start a run with parameters and learn its outcome. Expected business failures, such as an unknown template, must stop the run without running later stages.

## Decision

| Area | Decision | Rationale |
| --- | --- | --- |
| Trigger | `POST /v1/pipelines/{namespace}/{name}/runs` with `{"input": <json>}` starts a run; `input` becomes the first stage's task input (`null` when absent) | Reuses the run engine; stage 0 input was the only missing piece. |
| Scheduling | Triggered runs have `runs.scheduled_at` NULL and always start; `concurrencyPolicy` governs schedule ticks only | A caller asked for this run explicitly. A running triggered run still makes a `Forbid` schedule tick skip. |
| Idempotency | Optional `Idempotency-Key` header, unique per pipeline (`UNIQUE (pipeline_id, idempotency_key)`), kept as long as the run row; a repeat returns the existing run with 200 whatever the body or run state | Callers can retry safely; no key expiry job. |
| Outcome | The trigger is asynchronous (201 and the run); the caller polls `GET /v1/runs/{runId}` | No request is held open for a run of unbounded length. |
| Business failure | A handler error is reported as `failed`, terminal under protocol v1; the run fails at that stage and later stages never queue. No retry flag is added (superseded by ADR-0005) | The existing failure path already has these semantics. Transient failures also fail the run until a retry policy exists. |
| Auth | The endpoint is unauthenticated, like the rest of the API | Consistent with ADR-0002. (superseded by [ADR-0014](0014-authentication-and-authorization.md)) |

## Consequences

- Anyone who can reach the orchestrator can start runs; authentication is a separate decision. (superseded by [ADR-0014](0014-authentication-and-authorization.md))
- `Run.ScheduledAt` and the `scheduledAt` JSON field are absent for triggered runs; clients must tolerate that.
- Idempotency keys are never reclaimed while the run exists; deleting the pipeline deletes them. Superseded in part by [ADR-0006](0006-run-retention.md): a pruned run takes its key with it.

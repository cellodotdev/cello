# 0014. Authentication and authorization

- Status: Accepted
- Date: 2026-12-07

## Context

Every orchestrator route is open: the pipeline, run and task routes in `internal/pipelines/routes.go` and the worker protocol routes in `internal/workers/routes.go`. [ADR-0002](0002-worker-protocol.md) and [ADR-0004](0004-api-triggered-runs.md) deferred authentication "with the API as a whole". Anyone who can reach the service can trigger runs, read run data, register workers, claim tasks and read their inputs. Managed workers ([ADR-0013](0013-managed-worker-deployments.md)) need a credential they get without per-pipeline setup, and acie needs authenticated callers with namespace limits.

## Decision

### Mechanism

| Option | Outcome |
| --- | --- |
| Projected ServiceAccount tokens, validated with TokenReview (`authentication.k8s.io/v1`) through the allowed `k8s.io/client-go` | **Chosen for API clients, workers and the dashboard.** No new dependency, no keys to store. Kubernetes issues, rotates and revokes the tokens (pod or ServiceAccount deletion invalidates bound tokens). The audience stops reuse of tokens minted for other services. Out-of-cluster callers mint one with `kubectl create token`. Cost: one API-server round trip per new token, so results are cached. |
| Static keys read from a Secret | Rejected. The orchestrator would store or hash keys, watch the Secret for rotation, and map keys to namespaces by hand. Keys never expire. A static mode stays possible later without a protocol change (the SDKs send any `CELLO_TOKEN`). |
| In-process JWT validation against the cluster's OIDC discovery/JWKS | Rejected. It needs a JWT/JWKS dependency or hand-rolled signature checks, and it cannot see revocation of bound tokens. |
| mTLS | Rejected. It needs a certificate issuer (cert-manager) in every customer cluster. |
| Orchestrator-issued session token in the register response | Rejected. It changes the protocol, and the SDKs only send a `CredentialSource` token. |
| SubjectAccessReview (Kubernetes RBAC) for authorization | Rejected for now. It adds a review per request, and customers would write RBAC for every worker ServiceAccount (a per-namespace RoleBinding for managed workers). Revisit if grants inside a namespace must differ per operation. |

No new Go dependency: `k8s.io/client-go` is already in the depguard allowlist for `internal/app`.

### Authentication

- Header: `Authorization: Bearer <token>`. The token is a Kubernetes ServiceAccount token whose audience includes the orchestrator's `AUTH_AUDIENCE` (default `cello`).
- The orchestrator calls TokenReview with `spec.audiences: [AUTH_AUDIENCE]`. It accepts only `status.authenticated` with that audience in `status.audiences`. The default pod token (audience: the API server) is therefore refused.
- Results are cached for 60 s, keyed by the SHA-256 of the token, and never past the token's `exp`. A deleted pod or ServiceAccount is refused at most 60 s late.
- Only ServiceAccount principals are accepted. An authenticated non-ServiceAccount user gets 403 `forbidden`, because namespace scope derives from the ServiceAccount's namespace.
- `/healthz` and `/readyz` stay open. The metrics listener stays separate and unauthenticated (cluster-internal).
- Errors use the existing `{"code","error"}` body:

| Status | Code | When |
| --- | --- | --- |
| 401 (with `WWW-Authenticate: Bearer`) | `unauthenticated` | Missing, malformed, invalid, expired or wrong-audience token |
| 403 | `forbidden` | Valid credential, not permitted |
| 500 | `internal` | TokenReview unavailable |

- RBAC gained: `authentication.k8s.io` `tokenreviews` `create`. Not `system:auth-delegator`, which also grants SubjectAccessReview.

### Workers

- Workers use the same mechanism.
- Managed pods ([ADR-0013](0013-managed-worker-deployments.md)) get a projected volume `cello-token`: a `serviceAccountToken` with `audience: AUTH_AUDIENCE`, `expirationSeconds: 3600` and `path: token`, mounted read-only at `/var/run/secrets/cello.dev/serviceaccount`, and `CELLO_TOKEN_FILE=/var/run/secrets/cello.dev/serviceaccount/token`. It uses the stage's `worker.serviceAccountName` (default `default`). No Secret is created and the controller never reads token values.
- Hand-run and test workers set `CELLO_TOKEN` to a `kubectl create token <sa> --audience cello` token.
- Session binding: registration records the credential's subject. The subject is `pod:<pod-uid>` for a pod-bound token, else `serviceaccount:<namespace>/<name>`. Every later call on `/v1/workers/{workerId}...` (heartbeat, poll, result, input, output, drain, deregister) must present the same subject, else 403 `forbidden`. Unknown or non-UUID ids keep today's answers.
- Rotation means refresh, not re-register. The kubelet rewrites the projected token before it expires and the SDKs re-read the file per request. The new token has the same pod UID, so the session continues. Any token of the same ServiceAccount continues an unbound session.
- A credential with a different subject gets 403 on the session's routes. The SDK treats that as fatal, the process restarts and registers a new session, and the old session expires after `WORKER_TIMEOUT` with its tasks released.
- Operators can no longer drain or deregister another workload's worker by id. They scale or delete the pods instead.

### Authorization by namespace

These rules are defined here and enforced by `authn.Principal.Permits` and `ListNamespace`.

| Operation | Rule |
| --- | --- |
| Trigger, cancel, retry (`POST /v1/pipelines/{ns}/{name}/runs`, `POST /v1/runs/{id}/cancel\|retry`) | The pipeline's namespace equals the principal's ServiceAccount namespace, or the principal is cluster-wide |
| Run read (`GET /v1/runs/{id}`, `/events`, `/tasks`) | Same |
| Task read (`GET /v1/tasks/{id}`) | Task of a run: same. Bare task (no namespace): cluster-wide principals only |
| Task work (register with `scope`, poll, result, input, output) | `scope.namespace` equals the principal's namespace. Unscoped registration: cluster-wide principals only |
| Lists (`GET /v1/pipelines`, `/v1/runs`, `/v1/workers`, `/v1/queues`) | Filtered to permitted namespaces. A `namespace` query parameter only narrows. Outside the grant it gives an empty list, never 403 |

- Cluster-wide principals are listed in the orchestrator config `AUTH_CLUSTER_PRINCIPALS` (comma-separated `namespace/name` ServiceAccounts).
- Answers for unpermitted resources: when the namespace is named in the path (pipeline routes), 403 `forbidden`. When the resource is addressed by id only (runs, tasks, workers), the resource's existing 404 code (`run_not_found`, `task_not_found`, `worker_not_found`), so foreign ids are indistinguishable from absent ones. Worker-session binding (above) stays 403.
- Cross-namespace callers (for example an API in namespace A triggering pipelines in namespace B) need a cluster-wide grant. Finer grants are deferred.

### Dashboard

A later change implements the sign-in flow.

- The operator supplies a ServiceAccount token (`kubectl create token ... --audience cello --duration` of at most 24h).
- The browser keeps it in memory or `sessionStorage` only, never `localStorage` or cookies.
- In development, the Vite proxy adds `CELLO_DEV_TOKEN` to requests that carry no `Authorization`.

### Protocol documents

- `docs/protocol/worker-v1.md` replaces "No authentication in v1." with an Authentication section (header, audience, session binding, rotation, the managed-pod mount, and the v1 break: a worker without a credential is refused, SDK 0.2.0 and later send it). `unauthenticated` and `forbidden` join the error codes and 401/403 the endpoint table.
- `worker-v1.openapi.yaml` and `orchestrator-v1.openapi.yaml` gain `components.securitySchemes.serviceAccountToken` (`type: http`, `scheme: bearer`, `bearerFormat: JWT`), a root `security` requirement, `Unauthenticated` (401) and `Forbidden` (403) responses on every operation, and the two codes in the `Error.code` enum.

### Supersedes

- [ADR-0002](0002-worker-protocol.md), row "Authentication | None yet".
- [ADR-0004](0004-api-triggered-runs.md), row "Auth" and its consequence "Anyone who can reach the orchestrator can start runs; authentication is a separate decision."
- [ADR-0013](0013-managed-worker-deployments.md), section "Credentials".

## Consequences

- Every client needs a token.
- The worker protocol v1 breaks: a worker without a valid credential is refused with 401.
- A deleted pod or ServiceAccount is refused up to 60 s late (the cache).
- The orchestrator needs the `tokenreviews` `create` grant.
- Existing managed Deployments roll once when the token mount is added (the template hash changes).
- Interim: all authenticated ServiceAccounts are equal until the namespace rules are enforced.

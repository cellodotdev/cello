# Integration guide

How to install cello into a cluster you run: the secrets it needs, the database, one install path with Helm, one with Argo CD, the values per environment, and how pipelines and worker images belong in your own repository. Versions and what a release may break: [`compatibility.md`](compatibility.md). Deep reference: [`ENGINEERING.md`](ENGINEERING.md) §5 and §6.

## 1. Prerequisites

- Kubernetes 1.35 or newer and Postgres 17 or newer ([`compatibility.md`](compatibility.md), [ADR-0015](adr/0015-supported-postgres-versions.md)).
- The Prometheus Operator CRDs when `alerts`, `alerts.routing` or `metrics.serviceMonitor` are on (kube-prometheus-stack ships them). Without the Operator install with `--set alerts.enabled=false`.
- The images and the chart are public in GHCR (`ghcr.io/cellodotdev`); no registry login or `imagePullSecrets` is needed.

## 2. Secrets

The chart never creates a Secret. Create these in the release namespace before the first install; the migration Job reads the database Secret before anything else runs.

| Secret and key | Needed | Set by |
| --- | --- | --- |
| `cello-database`, key `DATABASE_URL` | always | `database.existingSecret`, `database.secretKey` |
| a Secret with the URL of the migrator role, default key `DATABASE_URL` | when migrations need a role with more rights than the runtime role | `migrations.database.existingSecret`, `migrations.database.secretKey` |
| a Secret with the CA certificate, key `ca.crt` | when the database uses a private CA | `database.caSecret.name`, `database.caSecret.key` |
| a Secret with the receiver URL, key `url` | when `alerts.routing.enabled` | `alerts.routing.secretName`, `alerts.routing.secretKey` |
| a Secret with `OTEL_EXPORTER_OTLP_HEADERS` | when the OTLP receiver needs credentials | `otlp.headersSecret.name`, `otlp.headersSecret.key` |
| a Secret with `S3_ACCESS_KEY_ID` and `S3_SECRET_ACCESS_KEY` | when payloads go to object storage | `extraEnv` with `secretKeyRef`, next to plain `S3_ENDPOINT` and `S3_BUCKET` entries |
| an image pull Secret | while GHCR is private | `imagePullSecrets` |

Object storage example:

```yaml
extraEnv:
  - {name: S3_ENDPOINT, value: s3.example.com}
  - {name: S3_BUCKET, value: cello-payloads}
  - name: S3_ACCESS_KEY_ID
    valueFrom: {secretKeyRef: {name: cello-s3, key: S3_ACCESS_KEY_ID}}
  - name: S3_SECRET_ACCESS_KEY
    valueFrom: {secretKeyRef: {name: cello-s3, key: S3_SECRET_ACCESS_KEY}}
```

## 3. Database

- **Roles.** The migrator owns the schema; the runtime role gets the grants of [`postgres-roles.sql`](postgres-roles.sql). One role for both is allowed.
- **TLS.** Set `sslmode` explicitly. `verify-full` with the CA of a private server needs `database.caSecret` and `sslrootcert=/etc/cello/database-ca/ca.crt` in the URL.
- **Pool sizing.** `replicas × (DB_MAX_OPEN_CONNS + 2) + 2` must fit under `max_connections` minus the reserved and other connections.

Details: [`ENGINEERING.md`](ENGINEERING.md) §5.

## 4. Install with Helm

```sh
helm install cello oci://ghcr.io/cellodotdev/charts/cello --version <v> -n cello --create-namespace -f values-staging.yaml
```

The chart installs the Pipeline CRD, runs the migration Job as a pre-install hook, then starts the orchestrator. `ingress.enabled` renders an Ingress for the API only (the `http` port of the Service, never the metrics port): set `ingress.host`, `ingress.className`, any controller `ingress.annotations` and, for TLS, `ingress.tls.secretName`, the name of a `kubernetes.io/tls` Secret that you create in the release namespace.

The orchestrator pod runs hardened (non-root as uid 65532, the RuntimeDefault seccomp profile, a read-only root filesystem, no capabilities), and the chart renders a `NetworkPolicy` for it (`networkPolicy.enabled`, default `true`; it needs a CNI that enforces policies). The API port is open to every source, since every call carries a token; narrow it with `networkPolicy.api.from`. The metrics port has no authentication and serves pprof when enabled, so only the `monitoring` namespace may reach it: set `networkPolicy.metrics.from` if your Prometheus runs elsewhere, and never publish that port through an Ingress or Route. Egress is not restricted unless you set `networkPolicy.egress.enabled`; then list Postgres, the Kubernetes API server and, where used, object storage and the OTLP receiver in `networkPolicy.egress.rules` (DNS is added by the chart). The ClusterRole holds only the verbs the orchestrator uses (`charts/cello/files/role.yaml`).

## 5. As a Helm dependency

```yaml
# Chart.yaml of your umbrella chart
dependencies:
  - name: cello
    version: 0.3.0
    repository: oci://ghcr.io/cellodotdev/charts
```

Your values go under `cello:`. The hooks and the CRD keep working because they are part of the subchart.

## 6. Argo CD

Register the OCI repository once (`enableOCI` is required):

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: cello-charts
  namespace: argocd
  labels:
    argocd.argoproj.io/secret-type: repository
stringData:
  type: helm
  name: cello-charts
  url: ghcr.io/cellodotdev/charts
  enableOCI: "true"
```

Then the Application (a copy of [`examples/deploy/argocd/application.yaml`](../examples/deploy/argocd/application.yaml); `make chart-test` fails when they differ):

<!-- begin examples/deploy/argocd/application.yaml -->
```yaml
apiVersion: argoproj.io/v1alpha1
kind: Application
metadata:
  name: cello
  namespace: argocd
spec:
  project: default
  sources:
    # The chart; its values come from the second source (the values file of the environment).
    - repoURL: ghcr.io/cellodotdev/charts
      chart: cello
      targetRevision: 0.3.0
      helm:
        valueFiles:
          - $values/deploy/cello/values-staging.yaml
    # Your repository: the values files and the Pipelines (examples/deploy/argocd/pipelines).
    - repoURL: https://github.com/acme/platform-config
      targetRevision: main
      ref: values
      path: deploy/cello/pipelines
  destination:
    server: https://kubernetes.default.svc
    namespace: cello
  syncPolicy:
    automated:
      prune: true
      selfHeal: true
    syncOptions:
      - CreateNamespace=true
```
<!-- end examples/deploy/argocd/application.yaml -->

The migration Job is a PreSync hook, so Argo CD runs it before it applies anything else. The database Secret must exist before the first sync. The values file of the environment lives in your repository (second source); `examples/deploy/values-staging.yaml` is the template for it.

## 7. Per-environment values

One values file per environment, kept in your repository:
[`values-dev.yaml`](../examples/deploy/values-dev.yaml), [`values-staging.yaml`](../examples/deploy/values-staging.yaml), [`values-production.yaml`](../examples/deploy/values-production.yaml).

| | dev | staging | production |
| --- | --- | --- | --- |
| Replicas | 1 | 2 | 2 |
| Prometheus Operator | no | yes | yes |
| Alerts | off | on, `CelloNoRecentSuccess` off, `CelloQueueBacklog` 200 | all on |
| Alert routing | none | Discord | webhook |
| SLO alerts | off with the alerts | on; `alerts.slo.targets` as shipped | on; tune `alerts.slo.targets` and the burn rate thresholds to your commitments |
| ServiceMonitor | off | on | on |
| Dashboards | on | on | on |
| Migration role | the runtime role | `cello-database-migrations` | `cello-database-migrations` |
| Database CA | none | `cello-db-ca` | `cello-db-ca` |
| Traces | off | Tempo | Tempo |
| Resources | chart default | chart default | requests 200m / 256Mi, memory limit 1Gi |
| Image | chart `appVersion` | chart `appVersion` | pin `image.digest` |
| Ingress | off | `ingress.*` if the API is used from outside the cluster | `ingress.*` if the API is used from outside the cluster |

The objectives (schedule delay 99% within 60 s, queue wait 95% within 300 s, run success 99% per pipeline) are in [`slo.md`](slo.md). `alerts.groups.slo.enabled` switches their recording rules and burn rate alerts, `alerts.slo.targets.{scheduleDelay,queueWait,runSuccess}` sets the targets and `alerts.thresholds.Cello<Objective>FastBurn` and `SlowBurn` set the burn rates (6 and 2 by default). The 30 day records need Prometheus to retain at least 30 days.

The dashboards query the datasource uid `prometheus`; the Grafana that loads them needs a Prometheus datasource with that uid (kube-prometheus-stack's default).

## 8. Pipelines and worker images

Pipelines live in your own Git repository, next to the values. Your CI builds the worker images and pins them by digest. With kustomize, an `images:` transformer rewrites the stage images; kustomize does not know the Pipeline kind, so tell it where the images are:

```yaml
# kustomization.yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - pipelines/orders.yaml
configurations:
  - kustomizeconfig.yaml
images:
  - name: worker-a
    newName: ghcr.io/acme/worker-a
    digest: sha256:<digest from your CI>
```

```yaml
# kustomizeconfig.yaml
images:
  - path: spec/stages/image
    kind: Pipeline
```

A stage that has a `worker` block runs its pods hardened: non-root as uid and gid 65532, the RuntimeDefault seccomp profile, no privilege escalation, a read-only root filesystem, all capabilities dropped, and a writable `/tmp`. An image that needs root, another uid or a writable directory other than `/tmp` sets `worker.podSecurityContext` and `worker.securityContext` on the stage; each replaces the default whole, it is not merged. Pods that the orchestrator already runs are replaced once when it starts with these defaults.

A stage `image: worker-a` then renders as `ghcr.io/acme/worker-a@sha256:...` (checked with `kubectl kustomize`). The Tilt rewrite of the dev environment (`k8s_kind` with `image_json_path`) does the same job in dev.

## 9. Upgrades

- CRD: [`ENGINEERING.md`](ENGINEERING.md) §6, "CRD upgrade". `helm upgrade` applies it.
- Migrations and rollback: [`ENGINEERING.md`](ENGINEERING.md) §5. Roll back by redeploying the previous chart, never with `migrate down`.
- What may break and the deprecation window: [`compatibility.md`](compatibility.md). Read [`upgrade-notes/`](upgrade-notes/TEMPLATE.md) of the target version first.
- Losing the database or the cluster: the disaster recovery runbook, [`runbooks/disaster-recovery.md`](runbooks/disaster-recovery.md).

## 10. Try it on kind

```sh
kind create cluster --name cello-try
kubectl create namespace cello
kubectl kustomize deploy/k8s/postgres |
  yq '(select(.kind == "StatefulSet") | .spec.template.spec.containers[0].image) = "postgres:17.5-alpine"' |
  kubectl apply -n cello -f -
kubectl -n cello rollout status statefulset/postgres
# DEV ONLY credentials
kubectl -n cello create secret generic cello-database --from-literal=DATABASE_URL='postgres://cello:cello@postgres.cello.svc:5432/cello?sslmode=disable'
helm install cello charts/cello -n cello -f examples/deploy/values-dev.yaml --wait   # the OCI reference once released
kubectl -n cello port-forward svc/cello 8080:8080 &
curl localhost:8080/healthz
```

The image of an unreleased version is not in GHCR: build it with `docker build -t cello-orchestrator:dev -f docker/orchestrator.Dockerfile .`, load it with `kind load docker-image cello-orchestrator:dev --name cello-try` and add `--set image.repository=cello-orchestrator --set image.tag=dev --set image.pullPolicy=Never`.

## 11. Verify release artifacts

Release images and the chart are signed keyless with cosign by the release workflow, and the orchestrator image carries an SPDX SBOM as an attestation. Cosign 3.x is required.

```sh
IDENTITY=https://github.com/cellodotdev/cello/.github/workflows/release.yml@refs/tags/v<v>
ISSUER=https://token.actions.githubusercontent.com

cosign verify ghcr.io/cellodotdev/cello-orchestrator:<v> \
  --certificate-identity "$IDENTITY" --certificate-oidc-issuer "$ISSUER"
cosign verify ghcr.io/cellodotdev/charts/cello:<v> \
  --certificate-identity "$IDENTITY" --certificate-oidc-issuer "$ISSUER"

# The packages of the SBOM
cosign verify-attestation --type spdxjson ghcr.io/cellodotdev/cello-orchestrator:<v> \
  --certificate-identity "$IDENTITY" --certificate-oidc-issuer "$ISSUER" |
  jq -r .payload | base64 -d | jq -r '.predicate.packages[].name'
```

The release workflow scans the orchestrator image with Trivy before it pushes anything and fails on a CRITICAL finding. Accepted findings live in `.trivyignore.yaml`: each needs a statement (why, who reviewed) and an `expired_at` at most 90 days after the review.

## 12. Argo CD health and sync order

**Health of a Pipeline.** Argo CD does not know the Pipeline kind, so it would call a Pipeline healthy as soon as it exists, even when the orchestrator rejects its schedule. Add this to `argocd-cm` (the same text as [`examples/deploy/argocd/argocd-cm.yaml`](../examples/deploy/argocd/argocd-cm.yaml); `kubectl -n argocd patch configmap argocd-cm --type merge --patch-file examples/deploy/argocd/argocd-cm.yaml` applies it). Key: `resource.customizations.health.cello.dev_Pipeline`.

```lua
hs = {status = "Progressing", message = "Waiting for the orchestrator to accept the pipeline"}
if obj.status == nil or obj.status.conditions == nil then return hs end
local accepted, suspended, workers
for _, c in ipairs(obj.status.conditions) do
  if c.type == "Accepted" then accepted = c end
  if c.type == "Suspended" then suspended = c end
  if c.type == "WorkersReady" then workers = c end
end
if accepted == nil then return hs end
if accepted.observedGeneration ~= nil and obj.metadata.generation ~= nil and accepted.observedGeneration < obj.metadata.generation then return hs end
if accepted.status == "False" then hs.status = "Degraded"; hs.message = accepted.reason .. ": " .. accepted.message; return hs end
if accepted.status ~= "True" then return hs end
if suspended ~= nil and suspended.status == "True" then hs.status = "Suspended"; hs.message = "spec.suspend is true"; return hs end
if workers ~= nil and workers.status == "False" then hs.message = workers.message; return hs end
hs.status = "Healthy"; hs.message = "Accepted"
return hs
```

An unaccepted Pipeline is Degraded with the reason and message of the `Accepted` condition, a Pipeline the orchestrator has not seen yet (or whose generation it has not read) is Progressing, `spec.suspend` shows as Suspended, and a `WorkersReady` condition that is False keeps it Progressing. The Lua is extended whenever a new readiness condition is added; `make argocd-test` checks it against sample Pipelines.

**Sync order.**

| Phase or wave | What | Why |
| --- | --- | --- |
| PreSync | the migration Job | the schema is current before the new orchestrator starts |
| wave -1 | the Pipeline CRD (annotated by the chart, with `Delete=false` so that pruning never deletes it) | Pipelines need the CRD |
| wave 0 | the orchestrator: ServiceAccount, RBAC, Service, Deployment | |
| wave 1 | your Pipelines, which must carry `argocd.argoproj.io/sync-wave: "1"` (see [`examples/deploy/argocd/pipelines/hello.yaml`](../examples/deploy/argocd/pipelines/hello.yaml)) | the orchestrator that accepts them is running |

The database Secret must exist before the sync, because the PreSync migration Job reads it. `make argocd-test-kind` rehearses all of this on a throwaway kind cluster (manual: it needs the branch pushed and a GitHub token).

## 13. Backup and disaster recovery

Postgres holds all run state: back it up with point-in-time recovery (CloudNativePG with a Barman object store, or your provider's PITR), keep Pipelines and values in Git, and back up the object storage bucket together with the database. What a restore recovers, the procedure per environment (kind, CloudNativePG, managed Postgres), what to expect afterwards and a rehearsal: [`runbooks/disaster-recovery.md`](runbooks/disaster-recovery.md).

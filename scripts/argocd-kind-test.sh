#!/usr/bin/env bash
# Syncs the chart with Argo CD on a throwaway kind cluster, the way a consumer does, and checks the sync order (CRD,
# orchestrator, Pipeline) and the health of a good and of an invalid Pipeline. Manual: needs Docker and the current commit
# pushed, because Argo CD fetches it from GitHub.
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=cello-argocd-test
IMAGE=cello-orchestrator:chart-test
ARGOCD_VERSION=v3.6.4
REPO=https://github.com/cellodotdev/cello

kc() {
  kubectl --context "kind-$CLUSTER" "$@"
}
# shellcheck source=lib/kind-postgres.sh
. scripts/lib/kind-postgres.sh
fail() {
  echo "argocd-kind-test: $*" >&2
  if kc -n argocd get applications >/dev/null 2>&1; then
    kc -n argocd get applications -o yaml |
      yq '.items[] | {"name": .metadata.name, "health": .status.health, "sync": .status.sync.status, "operation": .status.operationState, "history": .status.history}' >&2 || true
  fi
  exit 1
}

SHA="$(git rev-parse HEAD)"
[ -n "$(git branch -r --contains "$SHA")" ] || fail "commit $SHA is not on a pushed branch; push it first"

KUBECONFIG="$(mktemp)"
export KUBECONFIG
WORK="$(mktemp -d)"
cleanup() {
  kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
  rm -rf "$WORK" "$KUBECONFIG"
}
trap cleanup EXIT
kind_create_cluster
kind_load_orchestrator
kind_install_postgres
# The sample Pipeline lives in this namespace.
kc create namespace cello-dev

kc create namespace argocd
kc apply -n argocd --server-side --force-conflicts -f "https://raw.githubusercontent.com/argoproj/argo-cd/$ARGOCD_VERSION/manifests/install.yaml" >/dev/null
kc -n argocd rollout status deploy/argocd-repo-server --timeout=300s
kc -n argocd rollout status deploy/argocd-server --timeout=300s
kc -n argocd rollout status statefulset/argocd-application-controller --timeout=300s
kc -n argocd patch configmap argocd-cm --type merge --patch-file examples/deploy/argocd/argocd-cm.yaml

# The sample Application, with both sources pointing at this checkout and the image loaded into kind.
SHA="$SHA" REPO="$REPO" yq '
  .spec.sources[0] = {
    "repoURL": strenv(REPO), "targetRevision": strenv(SHA), "path": "charts/cello",
    "helm": {"valuesObject": {
      "image": {"repository": "cello-orchestrator", "tag": "chart-test", "pullPolicy": "Never"},
      "alerts": {"enabled": false},
      "migrations": {"database": {"existingSecret": "cello-database-migrations"}}}}} |
  .spec.sources[1] = {"repoURL": strenv(REPO), "targetRevision": strenv(SHA), "path": "examples/deploy/argocd/pipelines"}
' examples/deploy/argocd/application.yaml >"$WORK/cello.yaml"
kc apply -f "$WORK/cello.yaml"

echo "argocd-kind-test: waiting for the CRD"
for _ in $(seq 120); do
  kc get crd pipelines.cello.dev >/dev/null 2>&1 && break
  sleep 5
done
kc get crd pipelines.cello.dev >/dev/null 2>&1 || fail "Argo CD did not create the CRD"

SHA="$SHA" REPO="$REPO" yq '
  .metadata.name = "cello-invalid" |
  .spec.sources = [{"repoURL": strenv(REPO), "targetRevision": strenv(SHA), "path": "charts/cello/tests/argocd/kind"}] |
  .spec.destination.namespace = "invalid"
' examples/deploy/argocd/application.yaml >"$WORK/invalid.yaml"
kc apply -f "$WORK/invalid.yaml"

health() {
  kc -n argocd get application "$1" -o jsonpath='{.status.health.status}' 2>/dev/null || true
}
echo "argocd-kind-test: waiting for cello Healthy and cello-invalid Degraded (up to 10 minutes)"
for _ in $(seq 120); do
  [ "$(health cello)" = Healthy ] && [ "$(health cello-invalid)" = Degraded ] && break
  sleep 5
done
[ "$(health cello)" = Healthy ] || fail "cello is $(health cello), want Healthy"
[ "$(health cello-invalid)" = Degraded ] || fail "cello-invalid is $(health cello-invalid), want Degraded"

# The controller logs one line per synced resource, in the order Argo CD applied them. Argo CD keeps only the latest
# operation in the Application status, and a self-heal after the first sync replaces it, so the log is the record.
echo "argocd-kind-test: sync log of cello"
log="$(kc -n argocd logs statefulset/argocd-application-controller --tail=-1 | grep 'Adding resource result' |
  yq -p json -N 'select(.application == "cello") | .kind + "/" + .name + " " + .phase')"
printf '%s\n' "$log"
position() {
  printf '%s\n' "$log" | { grep -n "^$1 " || true; } | head -n1 | cut -d: -f1
}
migration="$(position Job/cello-migrate)"
crd="$(position CustomResourceDefinition/pipelines.cello.dev)"
deployment="$(position Deployment/cello)"
pipeline="$(position Pipeline/hello)"
[ -n "$migration" ] && [ -n "$crd" ] && [ -n "$deployment" ] && [ -n "$pipeline" ] ||
  fail "the sync log misses the migration Job, the CRD, the Deployment or the Pipeline"
[ "$migration" -lt "$crd" ] && [ "$crd" -lt "$deployment" ] && [ "$deployment" -lt "$pipeline" ] ||
  fail "sync order is migration $migration, CRD $crd, Deployment $deployment, Pipeline $pipeline; want that order"

created() {
  kc "${@:2}" get "$1" -o jsonpath='{.metadata.creationTimestamp}'
}
crd_created="$(created crd/pipelines.cello.dev)"
deployment_created="$(created deploy/cello -n cello)"
pipeline_created="$(created pipeline/hello -n cello-dev)"
[[ ! "$crd_created" > "$deployment_created" ]] && [[ ! "$deployment_created" > "$pipeline_created" ]] ||
  fail "creation times are CRD $crd_created, Deployment $deployment_created, Pipeline $pipeline_created"

echo "argocd-kind-test: ok"

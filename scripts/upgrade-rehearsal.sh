#!/usr/bin/env bash
# Rehearses an upgrade on a throwaway kind cluster: installs the previous release of the chart and its image from GHCR,
# starts a run, upgrades to the candidate built from this checkout while a second run is in flight, and checks the
# migration, the CRD and both runs. The log goes to .build/rehearsal/upgrade.log. Needs Docker.
#   PREVIOUS=0.3.0   the release to upgrade from
set -euo pipefail
cd "$(dirname "$0")/.."

PREVIOUS="${PREVIOUS:-0.3.0}"
mkdir -p .build/rehearsal
LOG=.build/rehearsal/upgrade.log
exec > >(tee "$LOG") 2>&1

CLUSTER=cello-upgrade
KIND_CONFIG=e2e/kind.yaml
IMAGE=cello-orchestrator:upgrade
KUBECONFIG="$PWD/.build/rehearsal/upgrade-kubeconfig"
export KUBECONFIG
kc() {
  kubectl --context "kind-$CLUSTER" "$@"
}
# shellcheck source=lib/kind-postgres.sh
. scripts/lib/kind-postgres.sh
# shellcheck source=lib/kind-e2e.sh
. scripts/lib/kind-e2e.sh

failures=0
results=()
expect() { # expect NAME EXPECTED OBSERVED OK
  results+=("| $1 | $2 | $3 |")
  if [ "$4" != true ]; then
    failures=$((failures + 1))
    echo "FAIL: $1: expected $2, observed $3"
  fi
}
step() { echo; echo "== $(date -u +%H:%M:%S) $*"; }

# GHCR credentials live in a temporary Docker and Helm configuration, never in the user's.
CREDS="$(mktemp -d)"
DOCKER_HOST="${DOCKER_HOST:-$(docker context inspect --format '{{.Endpoints.docker.Host}}')}"
export DOCKER_HOST
cleanup() {
  kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
  rm -rf "$CREDS"
}
trap cleanup EXIT

api() { # api METHOD PATH [BODY]
  curl -fsS -X "$1" -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' ${3:+-d "$3"} "http://localhost:38180$2"
}
run_state() { api GET "/v1/runs/$1" | yq -p=json '.state'; }
wait_run() { # wait_run ID STATE SECONDS
  local deadline=$((SECONDS + $3)) state=""
  while [ "$SECONDS" -lt "$deadline" ]; do
    state="$(run_state "$1" 2>/dev/null || true)"
    [ "$state" = "$2" ] && return 0
    [ "$state" = failed ] || [ "$state" = cancelled ] && break
    sleep 2
  done
  echo "run $1 is $state, wanted $2"
  return 1
}

step "creating the cluster and building the candidate"
kind_create_cluster &
cluster_pid=$!
e2e_build_images
wait "$cluster_pid"
kind_install_postgres
e2e_load_images

step "pulling release $PREVIOUS"
(
  export DOCKER_CONFIG="$CREDS/docker" HELM_REGISTRY_CONFIG="$CREDS/helm.json" HELM_CACHE_HOME="$CREDS/cache"
  mkdir -p "$DOCKER_CONFIG"
  docker pull "ghcr.io/cellodotdev/cello-orchestrator:$PREVIOUS"
  helm pull oci://ghcr.io/cellodotdev/charts/cello --version "$PREVIOUS" --destination "$CREDS"
)
# Docker's containerd image store keeps the whole multi-arch index, which kind cannot import: save one platform.
docker save --platform "linux/$(go env GOARCH)" -o "$CREDS/previous.tar" "ghcr.io/cellodotdev/cello-orchestrator:$PREVIOUS"
kind load image-archive "$CREDS/previous.tar" --name "$CLUSTER"

step "installing release $PREVIOUS"
# Only values that the previous chart has: a value that it lacks is dropped.
sets=()
for entry in nameOverride=orchestrator fullnameOverride=orchestrator alerts.enabled=false dashboards.enabled=false \
  migrations.database.existingSecret=cello-database-migrations; do
  key="${entry%%=*}"
  if helm show values "$CREDS/cello-$PREVIOUS.tgz" | yq -e ".${key} != null" >/dev/null 2>&1; then
    sets+=(--set "$entry")
  else
    echo "release $PREVIOUS has no value $key: not set"
  fi
done
kc create namespace cello-dev --dry-run=client -o yaml | kc apply -f -
kc apply -f deploy/k8s/dev/developer.yaml
kc apply -f e2e/cluster/nodeport.yaml
helm install cello "$CREDS/cello-$PREVIOUS.tgz" -n cello "${sets[@]}" --wait --timeout 5m
crd_generation_before="$(kc get crd pipelines.cello.dev -o jsonpath='{.metadata.generation}')"
echo "CRD generation before: $crd_generation_before"
until curl -fsS localhost:38180/readyz >/dev/null 2>&1; do sleep 2; done
TOKEN="$(kc -n cello-dev create token developer --audience cello --duration 1h)"

step "starting a pipeline and a run on release $PREVIOUS"
kc create namespace upgrade
cat <<YAML | kc apply -f -
apiVersion: cello.dev/v1alpha1
kind: Pipeline
metadata:
  name: upgrade
  namespace: upgrade
spec:
  stages:
    - name: items
      image: $CELLO_E2E_IMAGE_A
      worker: {replicas: {min: 1, max: 1}}
    - name: work
      image: $CELLO_E2E_IMAGE_A
      fanOut: PerItem
      batchSize: 1
      worker: {replicas: {min: 1, max: 1}, capacity: 2}
YAML
trigger() { # trigger ITEMS_JSON
  local deadline=$((SECONDS + 120)) out
  while [ "$SECONDS" -lt "$deadline" ]; do
    if out="$(api POST /v1/pipelines/upgrade/upgrade/runs "{\"input\":{\"items\":$1}}" 2>/dev/null)"; then
      printf '%s' "$out" | yq -p=json '.id'
      return 0
    fi
    sleep 2
  done
  return 1
}
quick="$(trigger '[{"ms":100}]')"
if wait_run "$quick" succeeded 180; then
  expect "Run on release $PREVIOUS" succeeded succeeded true
else
  expect "Run on release $PREVIOUS" succeeded "$(run_state "$quick")" false
fi
items='['
for i in $(seq 1 10); do items+='{"ms":20000},'; done
items="${items%,}]"
inflight="$(trigger "$items")"
until [ "$(api GET "/v1/runs/$inflight" | yq -p=json '.stages[1].tasks.assigned // 0')" -gt 0 ] 2>/dev/null; do sleep 1; done
echo "in-flight run $inflight has assigned tasks"

step "upgrading to the candidate"
( for _ in $(seq 1 180); do kc -n cello logs -f job/orchestrator-migrate >>"$LOG.migration" 2>/dev/null && break; sleep 1; done ) &
migration_logs=$!
helm upgrade cello charts/cello -n cello -f e2e/cluster/values.yaml \
  --set image.repository=cello-orchestrator --set "image.tag=$E2E_ORCH_TAG" --set image.pullPolicy=Never --wait --timeout 10m
wait "$migration_logs" || true
step "migration Job log"
cat "$LOG.migration" 2>/dev/null || echo "(the migration Job was gone before its log could be read)"
rm -f "$LOG.migration"

step "checking the result"
status="$(kc -n cello run migrate-status --rm -i --restart=Never --image="cello-orchestrator:$E2E_ORCH_TAG" --image-pull-policy=Never \
  --env=DATABASE_URL='postgres://cello:cello@postgres.cello.svc:5432/cello?sslmode=disable' -- migrate status 2>/dev/null)"
echo "$status"
if printf '%s\n' "$status" | awk '$1 ~ /^[0-9]+$/ { n++; if ($2 != "applied") { print "not applied: " $0; bad = 1 } } END { exit (bad || n == 0) }'; then
  expect "Migrations" "every migration applied" "every migration applied" true
else
  expect "Migrations" "every migration applied" "see the status above" false
fi
crd_generation_after="$(kc get crd pipelines.cello.dev -o jsonpath='{.metadata.generation}')"
echo "CRD generation after: $crd_generation_after"
expect "CRD" "applied by the upgrade (generation before $crd_generation_before)" "generation $crd_generation_after" true
available="$(kc -n cello get deploy orchestrator -o jsonpath='{.status.availableReplicas}')"
expect "Orchestrator" "2 replicas available" "$available available" "$([ "$available" = 2 ] && echo true || echo false)"
TOKEN="$(kc -n cello-dev create token developer --audience cello --duration 1h)"
if wait_run "$inflight" succeeded 600; then
  expect "In-flight run" "succeeded after the upgrade" succeeded true
else
  expect "In-flight run" "succeeded after the upgrade" "$(run_state "$inflight")" false
fi
after="$(trigger '[{"ms":100}]')"
if wait_run "$after" succeeded 180; then
  expect "New run on the candidate" succeeded succeeded true
else
  expect "New run on the candidate" succeeded "$(run_state "$after")" false
fi

step "results"
echo "| Check | Expected | Observed |"
echo "| --- | --- | --- |"
printf '%s\n' "${results[@]}"
if [ "$failures" -gt 0 ]; then
  echo "upgrade-rehearsal: $failures expectation(s) failed"
  e2e_diagnostics || true
  exit 1
fi
echo "upgrade-rehearsal: ok"

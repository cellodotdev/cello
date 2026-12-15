#!/usr/bin/env bash
# Runs the end-to-end tests on a throwaway kind cluster: builds the orchestrator and the e2e worker from this checkout,
# installs Postgres and the chart, and runs the Go tests of e2e/. Needs Docker.
#   E2E_KEEP=1   keep the cluster after the run and reuse it in the next one
#   E2E_RUN, E2E_SKIP   go test -run / -skip patterns
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER="${E2E_CLUSTER:-cello-e2e}"
KIND_CONFIG=e2e/kind.yaml
# The lib's orchestrator build is not used: e2e_build_images tags its own image.
IMAGE=cello-orchestrator:e2e
mkdir -p .build/e2e
# A private kubeconfig keeps the throwaway cluster out of the user's contexts.
KUBECONFIG="$PWD/.build/e2e/kubeconfig"
export KUBECONFIG
kc() {
  kubectl --context "kind-$CLUSTER" "$@"
}
# shellcheck source=lib/kind-postgres.sh
. scripts/lib/kind-postgres.sh
# shellcheck source=lib/kind-e2e.sh
. scripts/lib/kind-e2e.sh

status=1
cleanup() {
  if [ "$status" -ne 0 ]; then
    e2e_diagnostics || true
  fi
  if [ "${E2E_KEEP:-}" != 1 ]; then
    kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

if [ "${E2E_KEEP:-}" = 1 ] && kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
  e2e_build_images
else
  kind_create_cluster &
  cluster_pid=$!
  e2e_build_images
  wait "$cluster_pid"
  kind_install_postgres
fi
e2e_load_images
e2e_install_orchestrator e2e/cluster/values.yaml

CELLO_E2E_URL=http://localhost:38180 CELLO_E2E_KUBE_CONTEXT="kind-$CLUSTER" \
  go test -tags e2e -count=1 -timeout 40m -v ${E2E_RUN:+-run "$E2E_RUN"} ${E2E_SKIP:+-skip "$E2E_SKIP"} ./e2e/... && status=0 || status=$?
exit "$status"

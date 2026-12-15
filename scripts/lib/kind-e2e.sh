# Builds the images of the end-to-end tests and installs the orchestrator on the throwaway kind cluster; shared by
# scripts/e2e.sh and the rehearsals. Source it after scripts/lib/kind-postgres.sh and after defining CLUSTER and kc.

# Builds the orchestrator and the e2e worker, and exports E2E_ORCH_TAG, CELLO_E2E_IMAGE_A and CELLO_E2E_IMAGE_B.
e2e_build_images() {
  local id
  id="$(date +%s)-$$"
  E2E_ORCH_TAG="e2e-$id"
  docker build -q -t "cello-orchestrator:$E2E_ORCH_TAG" -f docker/orchestrator.Dockerfile . >/dev/null &
  local orch_pid=$!
  docker build -q -f e2e/worker/Dockerfile -t cello-e2e-worker:build . >/dev/null &
  local worker_pid=$!
  wait "$orch_pid" || return 1
  wait "$worker_pid" || return 1

  # The tags carry the image id: the kubelet does not pull a tag that a node already has, so a rebuilt image
  # under an old tag would run as the old one.
  id="$(docker image inspect -f '{{.Id}}' cello-e2e-worker:build | sed 's/^sha256://' | cut -c1-12)"
  docker tag cello-e2e-worker:build "cello-e2e-worker:a-$id"
  docker tag cello-e2e-worker:build "cello-e2e-worker:b-$id"
  export E2E_ORCH_TAG
  CELLO_E2E_IMAGE_A="cello-e2e-worker:a-$id"
  CELLO_E2E_IMAGE_B="cello-e2e-worker:b-$id"
  export CELLO_E2E_IMAGE_A CELLO_E2E_IMAGE_B
}

e2e_load_images() {
  kind load docker-image "cello-orchestrator:$E2E_ORCH_TAG" "$CELLO_E2E_IMAGE_A" "$CELLO_E2E_IMAGE_B" --name "$CLUSTER"
}

# Installs the chart with the values file, the developer ServiceAccount and the NodePort Service that the tests reach
# the API through (kind maps it to localhost:38180), and waits until the API is ready.
e2e_install_orchestrator() {
  local values="$1"
  shift
  kc create namespace cello-dev --dry-run=client -o yaml | kc apply -f -
  kc apply -f deploy/k8s/dev/developer.yaml
  kc apply -f e2e/cluster/nodeport.yaml
  helm upgrade --install cello charts/cello -n cello -f "$values" \
    --set image.repository=cello-orchestrator --set "image.tag=$E2E_ORCH_TAG" --set image.pullPolicy=Never \
    --wait --timeout 5m "$@"
  local i
  for i in $(seq 1 30); do
    curl -fsS localhost:38180/readyz >/dev/null 2>&1 && return 0
    sleep 2
  done
  echo "e2e: the orchestrator is not ready on localhost:38180" >&2
  return 1
}

e2e_diagnostics() {
  kc get pods -A -o wide || true
  kc -n cello logs deploy/orchestrator --all-containers --tail=300 || true
  kc get events -A --sort-by=.lastTimestamp | tail -100 || true
}

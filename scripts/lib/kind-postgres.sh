# Shared by scripts/chart-kind-test.sh, scripts/argocd-kind-test.sh and scripts/e2e.sh; source it after defining CLUSTER, IMAGE and kc.
# Postgres 17.5 is the minimum supported server (ADR-0015), so the throwaway clusters run it.

psql_exec() {
  kc -n cello exec -i statefulset/postgres -- psql -v ON_ERROR_STOP=1 -tA -U cello -d cello "$@"
}

# Creates the kind cluster (with $KIND_CONFIG when set).
kind_create_cluster() {
  kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
  kind create cluster --name "$CLUSTER" --wait 120s ${KIND_CONFIG:+--config "$KIND_CONFIG"}
}

# Builds the orchestrator image from this checkout and loads it into the kind cluster.
kind_load_orchestrator() {
  docker build -t "$IMAGE" -f docker/orchestrator.Dockerfile .
  kind load docker-image "$IMAGE" --name "$CLUSTER"
}

# Namespace cello with Postgres 17.5 (its image declares VOLUME /var/lib/postgresql/data, so the data volume mounts there:
# at the Postgres 18 path of the manifest the data would sit in an anonymous volume that a pod restart discards), the runtime role cello_app with the grants of docs/postgres-roles.sql, and the
# Secrets of deploy/k8s/chart-test.
kind_install_postgres() {
  kc create namespace cello
  kubectl kustomize deploy/k8s/postgres |
    yq '(select(.kind == "StatefulSet") | .spec.template.spec.containers[0].image) = "postgres:17.5-alpine" |
        (select(.kind == "StatefulSet") | .spec.template.spec.containers[0].volumeMounts[0].mountPath) = "/var/lib/postgresql/data"' |
    kc apply -n cello -f -
  kc -n cello rollout status statefulset/postgres --timeout=180s
  until psql_exec -c 'SELECT 1' >/dev/null 2>&1; do sleep 2; done

  # The migrator is the database owner.
  psql_exec <deploy/k8s/chart-test/roles.sql
  psql_exec -v app=cello_app -v migrator=cello -v schema=public <docs/postgres-roles.sql
  kc apply -f deploy/k8s/chart-test/secrets.yaml
}

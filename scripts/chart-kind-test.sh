#!/usr/bin/env bash
# Installs the chart on a throwaway kind cluster against Postgres 17 (the minimum supported server) and checks that the
# migration hook runs before the Deployment, that a failing migration stops an upgrade, and that the orchestrator
# starts as a role that has only the grants of docs/postgres-roles.sql. Needs Docker.
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=cello-chart-test
IMAGE=cello-orchestrator:chart-test
MIGRATIONS_URL='postgres://cello:cello@postgres.cello.svc:5432/cello?sslmode=disable'

kc() {
  kubectl --context "kind-$CLUSTER" "$@"
}
# shellcheck source=lib/kind-postgres.sh
. scripts/lib/kind-postgres.sh
fail() {
  echo "chart-kind-test: $*" >&2
  exit 1
}

# A private kubeconfig keeps the throwaway cluster out of the user's contexts: kind delete cluster
# would otherwise unset their current-context.
KUBECONFIG="$(mktemp)"
export KUBECONFIG
FORWARD_PID=
CHART_COPY=
PIPELINE=
cleanup() {
  if [ -n "$FORWARD_PID" ]; then
    kill "$FORWARD_PID" >/dev/null 2>&1 || true
    wait "$FORWARD_PID" >/dev/null 2>&1 || true
  fi
  kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
  rm -rf "$CHART_COPY" "$PIPELINE"
  rm -f "$KUBECONFIG"
}
trap cleanup EXIT
kind_create_cluster
kind_load_orchestrator
kind_install_postgres

# The guide's dev values, plus what the throwaway cluster needs.
SETS=(
  -f examples/deploy/values-dev.yaml
  --set image.repository=cello-orchestrator
  --set image.tag=chart-test
  --set image.pullPolicy=Never
  --set alerts.enabled=false
  --set migrations.database.existingSecret=cello-database-migrations
)
helm install cello charts/cello -n cello "${SETS[@]}" --wait --timeout 5m

echo "chart-kind-test: migrations ran before the Deployment"
created="$(kc -n cello get deploy cello -o jsonpath='{.metadata.creationTimestamp}')"
ran_first="$(psql_exec -c "SELECT date_trunc('second', max(tstamp)) <= '$created'::timestamptz FROM goose_db_version")"
[ "$ran_first" = t ] || fail "the last migration ran after the Deployment was created ($created)"

echo "chart-kind-test: every migration is applied"
status="$(kc -n cello run migrate-status --rm -i --restart=Never --image="$IMAGE" --image-pull-policy=Never \
  --env=DATABASE_URL="$MIGRATIONS_URL" -- migrate status)"
printf '%s\n' "$status"
printf '%s\n' "$status" | awk '$1 ~ /^[0-9]+$/ { n++; if ($2 != "applied") { print "not applied: " $0; bad = 1 } } END { exit (bad || n == 0) }' ||
  fail "migrate status does not report every migration as applied"

echo "chart-kind-test: the orchestrator serves as cello_app"
kc -n cello port-forward svc/cello 18080:8080 >/dev/null &
FORWARD_PID=$!
for path in healthz readyz; do
  curl -fsS --retry 10 --retry-connrefused --retry-delay 1 "http://localhost:18080/$path" >/dev/null ||
    fail "GET /$path did not answer 200"
done

echo "chart-kind-test: the metrics port is reachable only from the monitoring namespace"
# kind enforces NetworkPolicy through kindnet since 0.24. Kubelet probes are not affected, and the API port is open.
# The nodes pull busybox themselves: kind load fails with the multi-platform images of Docker's containerd store.
kc create namespace monitoring
kc create namespace netpol-other
probe() { # probe <namespace> <url>: fetch the URL from a pod of the namespace
  kc -n "$1" run "probe-$RANDOM" --rm -i --restart=Never --image=busybox:1.37 --quiet -- \
    wget -q -T 5 -O /dev/null "$2"
}
probe monitoring http://cello.cello.svc:8082/metrics || fail "the monitoring namespace cannot reach the metrics port"
if probe netpol-other http://cello.cello.svc:8082/metrics; then
  fail "a pod of another namespace reached the metrics port"
fi
probe netpol-other http://cello.cello.svc:8080/healthz || fail "a pod of another namespace cannot reach the API port"

echo "chart-kind-test: the CRD is installed before the Deployment"
kinds="$(helm get manifest cello -n cello | yq '.kind')"
crd_line="$(printf '%s\n' "$kinds" | grep -nx CustomResourceDefinition | cut -d: -f1)"
deploy_line="$(printf '%s\n' "$kinds" | grep -nx Deployment | cut -d: -f1)"
[ -n "$crd_line" ] && [ -n "$deploy_line" ] && [ "$crd_line" -lt "$deploy_line" ] ||
  fail "helm get manifest lists the CRD (line ${crd_line:-none}) after the Deployment (line ${deploy_line:-none})"
crd_created="$(kc get crd pipelines.cello.dev -o jsonpath='{.metadata.creationTimestamp}')"
[[ ! "$crd_created" > "$created" ]] || fail "the CRD ($crd_created) was created after the Deployment ($created)"

echo "chart-kind-test: the orchestrator accepts a Pipeline"
kc create namespace chart-test
PIPELINE="$(mktemp)"
cat >"$PIPELINE" <<'YAML'
apiVersion: cello.dev/v1alpha1
kind: Pipeline
metadata:
  name: kind-test
  namespace: chart-test
spec:
  stages:
    - name: extract
      image: busybox:1.37
YAML
kc apply --server-side --field-manager=chart-kind-test -f "$PIPELINE"
accepted=
for _ in $(seq 30); do
  accepted="$(kc -n chart-test get pipeline kind-test -o jsonpath='{.status.conditions[?(@.type=="Accepted")].status}')"
  [ "$accepted" = True ] && break
  sleep 2
done
[ "$accepted" = True ] || fail "the Pipeline kind-test was not Accepted within 60 s"

echo "chart-kind-test: helm upgrade applies a changed CRD"
CHART_COPY="$(mktemp -d)"
cp -R charts/cello "$CHART_COPY/cello"
yq -i '.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.chartTestNote = {"type": "string", "description": "kind test field"}' \
  "$CHART_COPY/cello/files/crds/cello.dev_pipelines.yaml"
helm upgrade cello "$CHART_COPY/cello" -n cello "${SETS[@]}" --wait --timeout 5m
[ "$(kc get crd pipelines.cello.dev -o jsonpath='{.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.chartTestNote.type}')" = string ] ||
  fail "the upgraded CRD has no chartTestNote field"
# kubectl validates strictly, so an unknown field would be rejected.
yq -i '.spec.chartTestNote = "hello"' "$PIPELINE"
kc apply --server-side --field-manager=chart-kind-test -f "$PIPELINE" || fail "the Pipeline with spec.chartTestNote was rejected"

echo "chart-kind-test: a failing migration stops the upgrade"
generation="$(kc -n cello get deploy cello -o jsonpath='{.metadata.generation}')"
if helm upgrade cello charts/cello -n cello "${SETS[@]}" \
  --set migrations.database.existingSecret=cello-database-broken --set logLevel=warn --wait --timeout 3m; then
  fail "helm upgrade succeeded with a broken migration Secret"
fi
[ "$(kc -n cello get deploy cello -o jsonpath='{.metadata.generation}')" = "$generation" ] ||
  fail "the Deployment changed although the migration failed"
[ "$(kc -n cello get deploy cello -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="LOG_LEVEL")].value}')" = debug ] ||
  fail "the Deployment's LOG_LEVEL changed although the migration failed"
[ "$(helm history cello -n cello -o json | yq '.[-1].status')" = failed ] || fail "the last release revision is not failed"

echo "chart-kind-test: uninstall keeps the CRD and the Pipelines"
helm uninstall cello -n cello --wait
kc get crd pipelines.cello.dev >/dev/null || fail "helm uninstall removed the CRD"
kc -n chart-test get pipeline kind-test >/dev/null || fail "helm uninstall removed the Pipeline kind-test"

echo "chart-kind-test: ok"

#!/usr/bin/env bash
# Lints the Helm chart and checks what it renders. Collects every failed assertion.
set -euo pipefail
cd "$(dirname "$0")/.."

CHART=charts/cello
OUT=.build/chart
failures=0

fail() {
  echo "chart-test: $*" >&2
  failures=$((failures + 1))
}

mkdir -p "$OUT" .build/kubeconform

render() {
  helm template cello "$CHART" --namespace cello "$@"
}

# CustomResourceDefinition has no schema in the catalogs; chart-kind-test.sh has the API server validate it.
# Every image is pinned: a tag other than latest, or a digest.
check_images() {
  local image last
  while IFS= read -r image; do
    [ -n "$image" ] || continue
    last="${image##*/}"
    if [[ "$image" == *:latest ]] || { [[ "$last" != *:* ]] && [[ "$last" != *@* ]]; }; then
      fail "$1 has the unpinned image $image"
    fi
  done < <(yq -N 'select(.spec.template.spec.containers) | .spec.template.spec.containers[].image' "$1")
}

validate() {
  kubeconform -strict -summary -kubernetes-version 1.37.0 -cache .build/kubeconform -skip CustomResourceDefinition \
    -schema-location default \
    -schema-location 'https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json' \
    "$1" || fail "kubeconform rejected $1"
  check_images "$1"
}

helm lint "$CHART" --strict || fail "helm lint failed"

render >"$OUT/default.yaml"
validate "$OUT/default.yaml"

for kind in Deployment Service ServiceAccount ClusterRole ClusterRoleBinding Role RoleBinding PrometheusRule Job CustomResourceDefinition ConfigMap NetworkPolicy; do
  n="$(yq "select(.kind == \"$kind\")" "$OUT/default.yaml" | yq -N '.kind' | grep -c . || true)"
  [ "$n" = 1 ] || fail "default render has $n $kind objects, want 1"
done

image="$(yq 'select(.kind == "Deployment") | .spec.template.spec.containers[0].image' "$OUT/default.yaml")"
app_version="$(yq '.appVersion' "$CHART/Chart.yaml")"
[ "$image" = "ghcr.io/cellodotdev/cello-orchestrator:$app_version" ] || fail "container image is $image"
[ "$(yq '.version' "$CHART/Chart.yaml")" = "$app_version" ] || fail "Chart.yaml version differs from appVersion $app_version"
# The orchestrator pod and the migration Job both run hardened: non-root with a fixed uid, the runtime's default seccomp
# profile, a read-only root filesystem, no privilege escalation and no capabilities.
for kind in Deployment Job; do
  pod() { local expr="$1"; shift; yq "select(.kind == \"$kind\") | .spec.template.spec.$expr" "$@" "$OUT/default.yaml"; }
  [ "$(pod 'securityContext.runAsNonRoot')" = true ] || fail "the $kind pod does not set runAsNonRoot"
  [ "$(pod 'securityContext.runAsUser')" = 65532 ] || fail "the $kind pod does not run as uid 65532"
  [ "$(pod 'securityContext.seccompProfile.type')" = RuntimeDefault ] || fail "the $kind pod does not use the RuntimeDefault seccomp profile"
  [ "$(pod 'containers[0].securityContext.readOnlyRootFilesystem')" = true ] || fail "the $kind container does not set readOnlyRootFilesystem"
  [ "$(pod 'containers[0].securityContext.allowPrivilegeEscalation')" = false ] || fail "the $kind container allows privilege escalation"
  [ "$(pod 'containers[0].securityContext.capabilities.drop' -o=json -I0)" = '["ALL"]' ] || fail "the $kind container does not drop ALL capabilities"
done

# Leader election: the Lease and the Events are granted by a Role in the release namespace, not by the ClusterRole.
[ "$(yq 'select(.kind == "Role") | .rules[] | select(.apiGroups[0] == "coordination.k8s.io" and .resources[0] == "leases") | .verbs | sort' -o=json -I0 "$OUT/default.yaml")" = '["create","get","patch","update"]' ] ||
  fail "the Role does not grant get, create, update and patch on leases"
[ "$(yq 'select(.kind == "Role") | .metadata.namespace' "$OUT/default.yaml")" = cello ] || fail "the Role is not in the release namespace"
[ "$(yq 'select(.kind == "ClusterRole") | .rules[] | select(.apiGroups[0] == "coordination.k8s.io") | .resources[0]' "$OUT/default.yaml")" = "" ] ||
  fail "the ClusterRole grants coordination.k8s.io"
[ "$(yq 'select(.kind == "Deployment") | .spec.template.spec.containers[0].env[] | select(.name == "LEADER_ELECTION_ID") | .value' "$OUT/default.yaml")" = cello-leader ] ||
  fail "the Deployment does not set LEADER_ELECTION_ID to cello-leader"

# Topology: one replica by default; more need leader election, and bring a PodDisruptionBudget.
deploy() { yq "select(.kind == \"Deployment\") | $1" "$2"; }
count() { yq -N "select(.kind == \"$1\") | .kind" "$2" | grep -c . || true; }
[ "$(deploy '.spec.replicas' "$OUT/default.yaml")" = 1 ] || fail "the default Deployment does not have 1 replica"
[ "$(count Ingress "$OUT/default.yaml")" = 0 ] || fail "the default render has an Ingress"
[ "$(count PodDisruptionBudget "$OUT/default.yaml")" = 0 ] || fail "the default render has a PodDisruptionBudget"
if render --set replicaCount=2 --set leaderElection.enabled=false >/dev/null 2>"$OUT/replicas-error.txt"; then
  fail "replicaCount=2 without leader election rendered"
elif ! grep -qF leaderElection.enabled "$OUT/replicas-error.txt"; then
  fail "the error for replicaCount=2 without leader election does not name leaderElection.enabled"
fi
render --set replicaCount=2 >"$OUT/replicas.yaml"
validate "$OUT/replicas.yaml"
[ "$(deploy '.spec.replicas' "$OUT/replicas.yaml")" = 2 ] || fail "replicaCount=2 does not set 2 replicas"
[ "$(count PodDisruptionBudget "$OUT/replicas.yaml")" = 1 ] || fail "replicaCount=2 does not render exactly 1 PodDisruptionBudget"
[ "$(yq 'select(.kind == "PodDisruptionBudget") | .spec.maxUnavailable' "$OUT/replicas.yaml")" = 1 ] || fail "the PodDisruptionBudget does not allow 1 unavailable pod"
render --set leaderElection.enabled=false >"$OUT/leader-off.yaml"
validate "$OUT/leader-off.yaml"
[ "$(count Role "$OUT/leader-off.yaml")" = 0 ] && [ "$(count RoleBinding "$OUT/leader-off.yaml")" = 0 ] || fail "leaderElection.enabled=false still renders a Role or RoleBinding"
[ "$(deploy '.spec.template.spec.containers[0].env[] | select(.name == "LEADER_ELECTION") | .value' "$OUT/leader-off.yaml")" = false ] || fail "leaderElection.enabled=false does not set LEADER_ELECTION=false"
render --set ingress.enabled=true --set ingress.host=cello.example.com --set ingress.tls.secretName=cello-tls >"$OUT/ingress.yaml"
validate "$OUT/ingress.yaml"
[ "$(count Ingress "$OUT/ingress.yaml")" = 1 ] || fail "ingress.enabled=true does not render exactly 1 Ingress"
[ "$(yq -N 'select(.kind == "Ingress") | .spec.rules[].http.paths[].backend.service.port.name' "$OUT/ingress.yaml" | sort -u)" = http ] || fail "the Ingress does not route to the http port only"
if yq 'select(.kind == "Ingress")' "$OUT/ingress.yaml" | grep -q metrics; then fail "the Ingress mentions metrics"; fi
[ "$(yq 'select(.kind == "Ingress") | .spec.tls[0].secretName' "$OUT/ingress.yaml")" = cello-tls ] || fail "ingress.tls.secretName is not the TLS secret"
render --set priorityClassName=high --set-json 'nodeSelector={"pool":"system"}' --set-json 'tolerations=[{"key":"k","operator":"Exists"}]' \
  --set-json 'topologySpreadConstraints=[{"maxSkew":1,"topologyKey":"topology.kubernetes.io/zone","whenUnsatisfiable":"ScheduleAnyway","labelSelector":{"matchLabels":{"app.kubernetes.io/name":"cello"}}}]' >"$OUT/scheduling.yaml"
validate "$OUT/scheduling.yaml"
[ "$(deploy '.spec.template.spec.priorityClassName' "$OUT/scheduling.yaml")" = high ] || fail "priorityClassName is not in the pod spec"
[ "$(deploy '.spec.template.spec.nodeSelector.pool' "$OUT/scheduling.yaml")" = system ] || fail "nodeSelector is not in the pod spec"
[ "$(deploy '.spec.template.spec.tolerations[0].key' "$OUT/scheduling.yaml")" = k ] || fail "tolerations are not in the pod spec"
[ "$(deploy '.spec.template.spec.topologySpreadConstraints[0].topologyKey' "$OUT/scheduling.yaml")" = topology.kubernetes.io/zone ] || fail "topologySpreadConstraints are not in the pod spec"

# Rollouts: the pod drains for the preStop sleep plus SHUTDOWN_TIMEOUT plus 10 s before the kubelet kills it.
grace() { yq 'select(.kind == "Deployment") | .spec.template.spec.terminationGracePeriodSeconds' "$1"; }
shutdown_timeout() { yq 'select(.kind == "Deployment") | .spec.template.spec.containers[0].env[] | select(.name == "SHUTDOWN_TIMEOUT") | .value' "$1"; }
prestop() { yq 'select(.kind == "Deployment") | .spec.template.spec.containers[0].lifecycle.preStop.sleep.seconds' "$1"; }
[ "$(grace "$OUT/default.yaml")" = 45 ] || fail "the default terminationGracePeriodSeconds is not 45"
[ "$(shutdown_timeout "$OUT/default.yaml")" = 30s ] || fail "the default SHUTDOWN_TIMEOUT is not 30s"
[ "$(prestop "$OUT/default.yaml")" = 5 ] || fail "the default preStop sleep is not 5 seconds"
[ "$(deploy '.spec.strategy.rollingUpdate.maxUnavailable' "$OUT/default.yaml")" = 0 ] || fail "the rolling update allows unavailable replicas"
[ "$(deploy '.spec.strategy.rollingUpdate.maxSurge' "$OUT/default.yaml")" = 1 ] || fail "the rolling update does not surge by 1"
render --set shutdown.timeoutSeconds=60 >"$OUT/shutdown.yaml"
validate "$OUT/shutdown.yaml"
[ "$(grace "$OUT/shutdown.yaml")" = 75 ] || fail "shutdown.timeoutSeconds=60 does not set terminationGracePeriodSeconds 75"
[ "$(shutdown_timeout "$OUT/shutdown.yaml")" = 60s ] || fail "shutdown.timeoutSeconds=60 does not set SHUTDOWN_TIMEOUT=60s"
for file in default shutdown; do
  timeout_s="$(shutdown_timeout "$OUT/$file.yaml")"
  [ "$(grace "$OUT/$file.yaml")" -ge $((${timeout_s%s} + $(prestop "$OUT/$file.yaml"))) ] || fail "$file: terminationGracePeriodSeconds is below the preStop sleep plus SHUTDOWN_TIMEOUT"
done
render --set shutdown.preStopSleepSeconds=0 >"$OUT/no-prestop.yaml"
validate "$OUT/no-prestop.yaml"
[ "$(prestop "$OUT/no-prestop.yaml")" = null ] || fail "shutdown.preStopSleepSeconds=0 still renders a preStop hook"

# Database pool and statement timeout.
env_of() { yq "select(.kind == \"Deployment\") | .spec.template.spec.containers[0].env[] | select(.name == \"$1\") | .value" "$2"; }
[ "$(env_of DB_MAX_OPEN_CONNS "$OUT/default.yaml")" = 10 ] && [ "$(env_of DB_MAX_IDLE_CONNS "$OUT/default.yaml")" = 5 ] &&
  [ "$(env_of DB_STATEMENT_TIMEOUT "$OUT/default.yaml")" = 30s ] || fail "the default pool settings are not 10, 5 and 30s"
[ "$(env_of DB_STARTUP_TIMEOUT "$OUT/default.yaml")" = 5m ] || fail "the default DB_STARTUP_TIMEOUT is not 5m"
render --set database.pool.maxOpenConns=20 --set database.pool.maxIdleConns=8 --set database.statementTimeout=45s --set database.startupTimeout=10m >"$OUT/pool.yaml"
validate "$OUT/pool.yaml"
[ "$(env_of DB_MAX_OPEN_CONNS "$OUT/pool.yaml")" = 20 ] && [ "$(env_of DB_MAX_IDLE_CONNS "$OUT/pool.yaml")" = 8 ] &&
  [ "$(env_of DB_STATEMENT_TIMEOUT "$OUT/pool.yaml")" = 45s ] || fail "database.pool and database.statementTimeout do not set the pool environment"
if render --set database.statementTimeout=soon >/dev/null 2>&1; then fail "helm template accepted database.statementTimeout=soon"; fi
[ "$(env_of DB_STARTUP_TIMEOUT "$OUT/pool.yaml")" = 10m ] || fail "database.startupTimeout does not set DB_STARTUP_TIMEOUT"
if render --set database.startupTimeout=soon >/dev/null 2>&1; then fail "helm template accepted database.startupTimeout=soon"; fi

# Probes. The /readyz deadline is 800 ms (readinessTimeout in internal/health): timeoutSeconds must stay at 1 or more.
probe_of() { yq "select(.kind == \"Deployment\") | .spec.template.spec.containers[0].$1.$2" "$3"; }
for probe in livenessProbe readinessProbe; do
  [ "$(probe_of "$probe" timeoutSeconds "$OUT/default.yaml")" = 2 ] && [ "$(probe_of "$probe" periodSeconds "$OUT/default.yaml")" = 10 ] &&
    [ "$(probe_of "$probe" failureThreshold "$OUT/default.yaml")" = 3 ] || fail "the default $probe is not timeout 2, period 10, failure threshold 3"
done
render --set probes.readiness.failureThreshold=6 >"$OUT/probes.yaml"
validate "$OUT/probes.yaml"
[ "$(probe_of readinessProbe failureThreshold "$OUT/probes.yaml")" = 6 ] || fail "probes.readiness.failureThreshold=6 does not reach the readinessProbe"
if render --set probes.readiness.timeoutSeconds=0 >/dev/null 2>&1; then fail "probes.readiness.timeoutSeconds=0 rendered; it must stay above the 800 ms /readyz deadline"; fi

# Cluster-wide ServiceAccounts.
render --set 'auth.clusterPrincipals={a/b,c/d}' >"$OUT/auth.yaml"
[ "$(yq 'select(.kind == "Deployment") | .spec.template.spec.containers[0].env[] | select(.name == "AUTH_CLUSTER_PRINCIPALS") | .value' "$OUT/auth.yaml")" = a/b,c/d ] ||
  fail "auth.clusterPrincipals does not set AUTH_CLUSTER_PRINCIPALS to a/b,c/d"
[ "$(yq 'select(.kind == "Deployment") | .spec.template.spec.containers[0].env[] | select(.name == "AUTH_CLUSTER_PRINCIPALS") | .name' "$OUT/default.yaml")" = "" ] ||
  fail "the default render sets AUTH_CLUSTER_PRINCIPALS"
render --set 'auth.payloadPrincipals={a/b,c/d}' >"$OUT/auth-payload.yaml"
[ "$(yq 'select(.kind == "Deployment") | .spec.template.spec.containers[0].env[] | select(.name == "AUTH_PAYLOAD_PRINCIPALS") | .value' "$OUT/auth-payload.yaml")" = a/b,c/d ] ||
  fail "auth.payloadPrincipals does not set AUTH_PAYLOAD_PRINCIPALS to a/b,c/d"
[ "$(yq 'select(.kind == "Deployment") | .spec.template.spec.containers[0].env[] | select(.name == "AUTH_PAYLOAD_PRINCIPALS") | .name' "$OUT/default.yaml")" = "" ] ||
  fail "the default render sets AUTH_PAYLOAD_PRINCIPALS"

# NetworkPolicy: the API is open (authenticated by token), the metrics port is reachable from the monitoring namespace only.
np() { local expr="$1" file="$2"; shift 2; yq "select(.kind == \"NetworkPolicy\") | $expr" "$@" "$file"; }
[ "$(np '.spec.policyTypes' "$OUT/default.yaml" -o=json -I0)" = '["Ingress"]' ] || fail "the default NetworkPolicy does not restrict ingress only"
[ "$(np '.spec.ingress[] | select(.ports[0].port == "http") | has("from")' "$OUT/default.yaml")" = false ] || fail "the default NetworkPolicy narrows the API port"
[ "$(np '.spec.ingress[] | select(.ports[0].port == "metrics") | .from[0].namespaceSelector.matchLabels["kubernetes.io/metadata.name"]' "$OUT/default.yaml")" = monitoring ] ||
  fail "the default NetworkPolicy does not admit the monitoring namespace to the metrics port"
render --set networkPolicy.enabled=false >"$OUT/networkpolicy-off.yaml"
if yq '.kind' "$OUT/networkpolicy-off.yaml" | grep -qx NetworkPolicy; then fail "networkPolicy.enabled=false still renders a NetworkPolicy"; fi
render --set networkPolicy.egress.enabled=true >"$OUT/networkpolicy-egress.yaml"
validate "$OUT/networkpolicy-egress.yaml"
[ "$(np '.spec.policyTypes' "$OUT/networkpolicy-egress.yaml" -o=json -I0)" = '["Ingress","Egress"]' ] || fail "networkPolicy.egress.enabled=true does not restrict egress"
[ "$(np '.spec.egress[0].ports[0].port' "$OUT/networkpolicy-egress.yaml")" = 53 ] || fail "the egress policy has no DNS rule first"
render --set networkPolicy.metrics.from=null >"$OUT/networkpolicy-no-metrics.yaml"
[ -z "$(np '.spec.ingress[] | select(.ports[0].port == "metrics") | .ports[0].port' "$OUT/networkpolicy-no-metrics.yaml")" ] ||
  fail "an empty networkPolicy.metrics.from still renders a metrics rule"
render --set 'networkPolicy.api.from[0].namespaceSelector.matchLabels.team=a' >"$OUT/networkpolicy-api.yaml"
[ "$(np '.spec.ingress[] | select(.ports[0].port == "http") | .from[0].namespaceSelector.matchLabels.team' "$OUT/networkpolicy-api.yaml")" = a ] ||
  fail "networkPolicy.api.from does not narrow the API port"

# Migration hook Job.
job() { local expr="$1"; shift; yq "select(.kind == \"Job\") | $expr" "$@"; }
[ "$(job '.metadata.annotations["helm.sh/hook"]' "$OUT/default.yaml")" = pre-install,pre-upgrade ] || fail "migration Job is not a pre-install,pre-upgrade hook"
[ "$(job '.metadata.annotations["argocd.argoproj.io/hook"]' "$OUT/default.yaml")" = PreSync ] || fail "migration Job is not an Argo CD PreSync hook"
[ "$(job '.spec.template.spec.containers[0].args' -o=json -I0 "$OUT/default.yaml")" = '["migrate","up"]' ] || fail "migration Job args are not migrate up"
[ "$(job '.spec.template.spec.containers[0].env[] | select(.name == "DATABASE_URL") | .valueFrom.secretKeyRef.name' "$OUT/default.yaml")" = cello-database ] ||
  fail "migration Job does not read the Secret cello-database"
render --set migrations.database.existingSecret=cello-db-admin >"$OUT/migrations-secret.yaml"
[ "$(job '.spec.template.spec.containers[0].env[] | select(.name == "DATABASE_URL") | .valueFrom.secretKeyRef.name' "$OUT/migrations-secret.yaml")" = cello-db-admin ] ||
  fail "migrations.database.existingSecret does not change the migration Job's Secret"
render --set migrations.enabled=false >"$OUT/migrations-off.yaml"
if yq '.kind' "$OUT/migrations-off.yaml" | grep -qx Job; then fail "migrations.enabled=false still renders a Job"; fi
svc_name="$(yq 'select(.kind == "Service") | .spec.selector["app.kubernetes.io/name"]' "$OUT/default.yaml")"
job_name="$(job '.spec.template.metadata.labels["app.kubernetes.io/name"]' "$OUT/default.yaml")"
[ "$svc_name" != "$job_name" ] || fail "migration Job pod matches the Service selector ($job_name)"

# Pipeline CRD.
[ "$(yq -o=json -I0 'select(.kind == "CustomResourceDefinition") | .spec' "$OUT/default.yaml")" = "$(yq -o=json -I0 '.spec' deploy/k8s/crds/cello.dev_pipelines.yaml)" ] ||
  fail "the rendered CRD spec differs from deploy/k8s/crds/cello.dev_pipelines.yaml"
[ "$(yq 'select(.kind == "CustomResourceDefinition") | .metadata.annotations["helm.sh/resource-policy"]' "$OUT/default.yaml")" = keep ] ||
  fail "the CRD does not carry helm.sh/resource-policy: keep"
render --set crds.install=false >"$OUT/crds-off.yaml"
if yq '.kind' "$OUT/crds-off.yaml" | grep -qx CustomResourceDefinition; then fail "crds.install=false still renders the CRD"; fi
# Argo CD sync order: the CRD at wave -1, the orchestrator at wave 0, Pipelines at wave 1 or later.
[ "$(yq 'select(.kind == "CustomResourceDefinition") | .metadata.annotations["argocd.argoproj.io/sync-wave"]' "$OUT/default.yaml")" = -1 ] ||
  fail "the CRD is not at Argo CD sync wave -1"
if [ "$(yq -N 'select(.kind == "Deployment") | .metadata.annotations["argocd.argoproj.io/sync-wave"]' "$OUT/default.yaml")" != null ]; then
  fail "the Deployment has a sync wave; the orchestrator belongs to wave 0"
fi
for file in examples/deploy/argocd/pipelines/*.yaml; do
  wave="$(yq '.metadata.annotations["argocd.argoproj.io/sync-wave"]' "$file")"
  [ "$wave" != null ] && [ "$wave" -ge 1 ] || fail "$file is not at Argo CD sync wave 1 or later"
done

# ServiceMonitor.
if yq '.kind' "$OUT/default.yaml" | grep -qx ServiceMonitor; then fail "default values render a ServiceMonitor"; fi
render --set metrics.serviceMonitor.enabled=true,metrics.serviceMonitor.labels.release=kube-prometheus-stack >"$OUT/servicemonitor.yaml"
validate "$OUT/servicemonitor.yaml"
sm() { yq "select(.kind == \"ServiceMonitor\") | $1" "$OUT/servicemonitor.yaml"; }
for key in $(sm '.spec.selector.matchLabels | keys | .[]'); do
  want="$(sm ".spec.selector.matchLabels[\"$key\"]")"
  got="$(yq "select(.kind == \"Service\") | .metadata.labels[\"$key\"]" "$OUT/servicemonitor.yaml")"
  [ "$want" = "$got" ] || fail "the ServiceMonitor selects $key=$want but the Service has $key=$got"
done
[ "$(sm '.spec.endpoints[0].honorLabels')" = true ] || fail "the ServiceMonitor does not set honorLabels"
[ "$(sm '.spec.endpoints[0].port')" = metrics ] || fail "the ServiceMonitor does not scrape the metrics port"
[ "$(sm '.metadata.labels.release')" = kube-prometheus-stack ] || fail "metrics.serviceMonitor.labels is not on the ServiceMonitor"
# ADR-0008: scraping is declared by a ServiceMonitor, never by pod annotations.
[ "$(grep -c 'prometheus.io/scrape' "$OUT/default.yaml" || true)" = 0 ] || fail "the default render has scrape annotations"

# Dashboards.
for file in charts/cello/files/dashboards/*.json; do
  name="$(basename "$file")"
  want="$(yq -p=json -o=json -I0 'sort_keys(..)' "$file")"
  got="$(yq "select(.kind == \"ConfigMap\") | .data[\"$name\"]" "$OUT/default.yaml" | yq -p=json -o=json -I0 'sort_keys(..)' -)"
  [ "$want" = "$got" ] || fail "the dashboards ConfigMap differs from $file"
done
[ "$(yq 'select(.kind == "ConfigMap") | .metadata.labels.grafana_dashboard' "$OUT/default.yaml")" = 1 ] || fail "the dashboards ConfigMap has no grafana_dashboard label"
render --set dashboards.sidecarLabel=team_dash >"$OUT/dashboards-label.yaml"
[ "$(yq 'select(.kind == "ConfigMap") | .metadata.labels.team_dash' "$OUT/dashboards-label.yaml")" = 1 ] || fail "dashboards.sidecarLabel is not the ConfigMap label"
render --set dashboards.enabled=false >"$OUT/dashboards-off.yaml"
if yq '.kind' "$OUT/dashboards-off.yaml" | grep -qx ConfigMap; then fail "dashboards.enabled=false still renders the ConfigMap"; fi

# OTLP.
[ "$(grep -c OTEL_EXPORTER_OTLP "$OUT/default.yaml" || true)" = 0 ] || fail "the default render sets an OTLP variable"
render --set otlp.endpoint=http://tempo:4318 >"$OUT/otlp.yaml"
validate "$OUT/otlp.yaml"
[ "$(yq 'select(.kind == "Deployment") | .spec.template.spec.containers[0].env[] | select(.name == "OTEL_EXPORTER_OTLP_ENDPOINT") | .value' "$OUT/otlp.yaml")" = http://tempo:4318 ] ||
  fail "otlp.endpoint does not render OTEL_EXPORTER_OTLP_ENDPOINT"
if grep -q OTEL_EXPORTER_OTLP_HEADERS "$OUT/otlp.yaml"; then fail "OTEL_EXPORTER_OTLP_HEADERS is set without a headers Secret"; fi
render --set otlp.endpoint=http://tempo:4318,otlp.headersSecret.name=tempo-auth >"$OUT/otlp-headers.yaml"
[ "$(yq 'select(.kind == "Deployment") | .spec.template.spec.containers[0].env[] | select(.name == "OTEL_EXPORTER_OTLP_HEADERS") | .valueFrom.secretKeyRef.name' "$OUT/otlp-headers.yaml")" = tempo-auth ] ||
  fail "otlp.headersSecret.name does not render OTEL_EXPORTER_OTLP_HEADERS from the Secret"

# Image digest.
digest="sha256:$(printf 'a%.0s' $(seq 64))"
render --set "image.digest=$digest" >"$OUT/digest.yaml"
validate "$OUT/digest.yaml"
[ "$(yq 'select(.kind == "Deployment") | .spec.template.spec.containers[0].image' "$OUT/digest.yaml")" = "ghcr.io/cellodotdev/cello-orchestrator@$digest" ] ||
  fail "image.digest does not render repository@digest"
if render --set image.digest=sha256:short >/dev/null 2>&1; then fail "helm template accepted a malformed image.digest"; fi

# Example values and the Argo CD Application of the integration guide.
for file in examples/deploy/values-*.yaml; do
  name="$(basename "$file" .yaml)"
  render -f "$file" >"$OUT/example-$name.yaml"
  validate "$OUT/example-$name.yaml"
  rules="$(yq -N 'select(.kind == "PrometheusRule") | .kind' "$OUT/example-$name.yaml" | grep -c . || true)"
  case "$name" in
    values-dev) [ "$rules" = 0 ] || fail "$file renders $rules PrometheusRule objects, want 0" ;;
    *) [ "$rules" = 1 ] || fail "$file renders $rules PrometheusRule objects, want 1" ;;
  esac
done
validate examples/deploy/argocd/application.yaml
guide_application() {
  awk '/<!-- begin examples\/deploy\/argocd\/application.yaml -->/ { inside = 1; next } /<!-- end examples\/deploy\/argocd\/application.yaml -->/ { inside = 0 } inside && !/^```/' docs/integration.md
}
diff <(guide_application) examples/deploy/argocd/application.yaml >/dev/null ||
  fail "docs/integration.md differs from examples/deploy/argocd/application.yaml between its markers"

# Dev environment: the values Tilt renders the chart with.
render -f deploy/k8s/dev/orchestrator-values.yaml >"$OUT/dev.yaml"
validate "$OUT/dev.yaml"
dev() { yq "select(.kind == \"Deployment\") | $1" "$OUT/dev.yaml"; }
[ "$(dev '.metadata.name')" = orchestrator ] || fail "the dev Deployment is not named orchestrator"
[ "$(dev '.spec.template.metadata.annotations["prometheus.io/scrape"]')" = true ] || fail "podAnnotations are not on the pod"
[ "$(dev '.spec.template.spec.containers[0].env[] | select(.name == "S3_ACCESS_KEY_ID") | .valueFrom.secretKeyRef.name')" = rustfs-credentials ] ||
  fail "extraEnv does not keep valueFrom"
[ "$(dev '.spec.template.spec.containers[0].env[] | select(.name == "PPROF_ENABLED") | .value')" = true ] || fail "extraEnv does not append the entries"
if yq '.kind' "$OUT/dev.yaml" | grep -qxE 'Job|PrometheusRule|ConfigMap'; then fail "the dev values render a Job, a PrometheusRule or a ConfigMap"; fi

# Notification routing.
ROUTING='alerts.routing.enabled=true,alerts.routing.secretName=cello-alerts'
if yq '.kind' "$OUT/default.yaml" | grep -qx AlertmanagerConfig; then fail "default values render an AlertmanagerConfig"; fi
for receiver in discord webhook; do
  render --set "$ROUTING,alerts.routing.receiver=$receiver" >"$OUT/routing-$receiver.yaml"
  validate "$OUT/routing-$receiver.yaml"
  config="$(yq 'select(.kind == "AlertmanagerConfig")' "$OUT/routing-$receiver.yaml")"
  [ "$(printf '%s\n' "$config" | yq '.spec.receivers[0].name')" = "$receiver" ] || fail "$receiver: receiver name"
  if printf '%s\n' "$config" | grep -Eq 'https?://'; then fail "$receiver: the AlertmanagerConfig contains a URL"; fi
done
[ "$(yq 'select(.kind == "AlertmanagerConfig") | .spec.receivers[0].discordConfigs[0].apiURL' -o=json -I0 "$OUT/routing-discord.yaml")" = '{"name":"cello-alerts","key":"url"}' ] ||
  fail "discord: apiURL is not the Secret key selector"
[ "$(yq 'select(.kind == "AlertmanagerConfig") | .spec.receivers[0].webhookConfigs[0].urlSecret' -o=json -I0 "$OUT/routing-webhook.yaml")" = '{"name":"cello-alerts","key":"url"}' ] ||
  fail "webhook: urlSecret is not the Secret key selector"
if render --set alerts.routing.enabled=true >/dev/null 2>"$OUT/routing-error.txt"; then
  fail "alerts.routing.enabled=true without a secretName rendered"
elif ! grep -qF alerts.routing.secretName "$OUT/routing-error.txt"; then
  fail "the error for a missing alerts.routing.secretName does not name the value"
fi

# Private database CA.
if [ "$(yq 'select(.kind == "Deployment") | .spec.template.spec.volumes' "$OUT/default.yaml")" != null ] ||
  [ "$(yq 'select(.kind == "Deployment") | .spec.template.spec.containers[0].volumeMounts' "$OUT/default.yaml")" != null ]; then
  fail "default render has a volume or mount"
fi
render --set database.caSecret.name=pg-ca >"$OUT/database-ca.yaml"
validate "$OUT/database-ca.yaml"
[ "$(yq 'select(.kind == "Deployment") | .spec.template.spec.volumes[0]' -o=json -I0 "$OUT/database-ca.yaml")" = '{"name":"database-ca","secret":{"secretName":"pg-ca","items":[{"key":"ca.crt","path":"ca.crt"}]}}' ] ||
  fail "database.caSecret.name does not render the database-ca volume"
[ "$(yq 'select(.kind == "Deployment") | .spec.template.spec.containers[0].volumeMounts[0]' -o=json -I0 "$OUT/database-ca.yaml")" = '{"name":"database-ca","mountPath":"/etc/cello/database-ca","readOnly":true}' ] ||
  fail "database.caSecret.name does not render the database-ca mount"

if render --set bogus=1 >/dev/null 2>&1; then fail "helm template accepted the unknown value bogus"; fi
if helm lint "$CHART" --set bogus=1 >/dev/null 2>&1; then fail "helm lint accepted the unknown value bogus"; fi
if render --set image.tag=latest >/dev/null 2>&1; then fail "helm template accepted image.tag=latest"; fi

if [ "$failures" -gt 0 ]; then
  echo "chart-test: $failures failure(s)" >&2
  exit 1
fi
echo "chart-test: ok"

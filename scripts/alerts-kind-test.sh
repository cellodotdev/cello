#!/usr/bin/env bash
# Applies the monitoring objects the chart renders to a throwaway kind cluster that has the Prometheus
# Operator CRDs, so that the API server validates them. Needs Docker and PROMETHEUS_OPERATOR_VERSION.
set -euo pipefail
cd "$(dirname "$0")/.."

: "${PROMETHEUS_OPERATOR_VERSION:?set PROMETHEUS_OPERATOR_VERSION (make alerts-test-kind does)}"
CLUSTER=cello-alerts-test
CRDS="https://raw.githubusercontent.com/prometheus-operator/prometheus-operator/$PROMETHEUS_OPERATOR_VERSION/example/prometheus-operator-crd"

kc() {
  kubectl --context "kind-$CLUSTER" "$@"
}

# A private kubeconfig keeps the throwaway cluster out of the user's contexts: kind delete cluster
# would otherwise unset their current-context.
KUBECONFIG="$(mktemp)"
export KUBECONFIG
trap 'kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true; rm -f "$KUBECONFIG"' EXIT
kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
kind create cluster --name "$CLUSTER" --wait 120s

for crd in alertmanagerconfigs prometheusrules servicemonitors; do
  kc apply --server-side -f "$CRDS/monitoring.coreos.com_$crd.yaml"
done
# kubectl wait fails at once, instead of waiting, while a new CRD has no .status.conditions yet
# ("accessor error: <nil> is of the type <nil>"), so it is retried until the API server has set them.
established=
for _ in 1 2 3 4 5 6 7 8 9 10; do
  if kc wait --for=condition=Established --timeout=60s \
    crd/alertmanagerconfigs.monitoring.coreos.com crd/prometheusrules.monitoring.coreos.com crd/servicemonitors.monitoring.coreos.com; then
    established=1
    break
  fi
  sleep 2
done
[ -n "$established" ] || { echo "alerts-test-kind: the CRDs were not Established" >&2; exit 1; }

kc create namespace cello
for receiver in discord webhook; do
  helm template cello charts/cello --namespace cello \
    --set "alerts.routing.enabled=true,alerts.routing.secretName=cello-alerts,alerts.routing.receiver=$receiver" \
    --set metrics.serviceMonitor.enabled=true \
    --show-only templates/prometheusrule.yaml --show-only templates/alertmanagerconfig.yaml --show-only templates/servicemonitor.yaml |
    kc apply -n cello -f -
  got="$(kc get alertmanagerconfig cello -n cello -o jsonpath='{.spec.receivers[0].name}')"
  if [ "$got" != "$receiver" ]; then
    echo "alerts-test-kind: AlertmanagerConfig receiver is \"$got\", want \"$receiver\"" >&2
    exit 1
  fi
  groups="$(kc get prometheusrule cello -n cello -o jsonpath='{.spec.groups[*].name}' | wc -w | tr -d ' ')"
  if [ "$groups" != 9 ]; then
    echo "alerts-test-kind: PrometheusRule has $groups groups, want 9" >&2
    exit 1
  fi
  kc -n cello get servicemonitor cello >/dev/null || {
    echo "alerts-test-kind: the ServiceMonitor cello was not created" >&2
    exit 1
  }
done
echo "alerts-test-kind: ok"

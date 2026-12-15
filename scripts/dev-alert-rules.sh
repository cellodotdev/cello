#!/usr/bin/env bash
# Prints the ConfigMap prometheus-rules for the dev Prometheus: the chart's alert rules, rendered with the dev values.
set -euo pipefail
cd "$(dirname "$0")/.."

mkdir -p .build/dev
scripts/alerts-render.sh -f deploy/k8s/dev/alerts-values.yaml >.build/dev/cello.rules.yaml
kubectl create configmap prometheus-rules --namespace observability \
  --from-file=cello.rules.yaml=.build/dev/cello.rules.yaml --dry-run=client -o yaml |
  yq '.metadata.labels = {"app.kubernetes.io/name": "prometheus", "app.kubernetes.io/part-of": "cello"}'

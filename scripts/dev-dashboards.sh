#!/usr/bin/env bash
# Prints the ConfigMap grafana-dashboards for the dev Grafana: the chart's dashboards, as the chart renders them.
set -euo pipefail
cd "$(dirname "$0")/.."

helm template cello charts/cello --namespace observability --set dashboards.enabled=true --show-only templates/dashboards.yaml |
  yq '.metadata.name = "grafana-dashboards" | .metadata.namespace = "observability" | .metadata.labels = {"app.kubernetes.io/name": "grafana", "app.kubernetes.io/part-of": "cello"} | del(.metadata.annotations)'

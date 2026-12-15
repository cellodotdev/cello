#!/usr/bin/env bash
# Prints the rule file (spec of the PrometheusRule) that the chart renders. Extra arguments go to helm template.
set -euo pipefail
cd "$(dirname "$0")/.."

helm template cello charts/cello --namespace cello "$@" --show-only templates/prometheusrule.yaml | yq '.spec'

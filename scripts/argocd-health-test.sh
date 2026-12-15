#!/usr/bin/env bash
# Checks the Argo CD health customization against sample Pipelines: every fixture in charts/cello/tests/argocd is
# named after the status Argo CD must report for it. Offline: the argocd CLI evaluates the Lua itself.
set -euo pipefail
cd "$(dirname "$0")/.."

CM=examples/deploy/argocd/argocd-cm.yaml
failures=0
for fixture in charts/cello/tests/argocd/*.yaml; do
  want="$(basename "$fixture" .yaml)"
  want="$(tr '[:lower:]' '[:upper:]' <<<"${want:0:1}")${want:1}"
  got="$(KUBECONFIG=/dev/null argocd admin settings resource-overrides health "$fixture" --argocd-cm-path "$CM" 2>/dev/null |
    sed -n 's/^STATUS: //p')"
  if [ "$got" != "$want" ]; then
    echo "argocd-test: $fixture is $got, want $want" >&2
    failures=$((failures + 1))
  fi
done
if [ "$failures" -gt 0 ]; then
  exit 1
fi
echo "argocd-test: ok"

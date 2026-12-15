#!/usr/bin/env bash
# Checks that every alert the chart renders has a complete runbook, that every alert runbook (Cello*.md) has an alert and
# that every relative link in docs/runbooks resolves.
set -euo pipefail
cd "$(dirname "$0")/.."

failures=0
fail() {
  echo "runbooks-check: $*" >&2
  failures=$((failures + 1))
}

mkdir -p .build
rules=.build/runbooks.rules.yaml
scripts/alerts-render.sh >"$rules"

alerts="$(yq '.groups[].rules[] | select(has("alert")) | .alert' "$rules")"
[ -n "$alerts" ] || fail "the default render has no alert rules"

for alert in $alerts; do
  file="docs/runbooks/$alert.md"
  if [ ! -f "$file" ]; then
    fail "runbook missing for alert $alert: $file"
    continue
  fi
  for heading in Meaning Impact Diagnosis Remediation; do
    grep -qx "## $heading" "$file" || fail "$file: missing heading \"## $heading\""
  done
  url="$(ALERT="$alert" yq '.groups[].rules[] | select(.alert == strenv(ALERT)) | .annotations.runbook_url' "$rules")"
  case "$url" in
    */docs/runbooks/"$alert".md) ;;
    *) fail "alert $alert: runbook_url $url does not end with /docs/runbooks/$alert.md" ;;
  esac
  for metric in $(grep -oE '\b(cello|kube)_[a-z0-9_]+' "$file" | sort -u); do
    grep -qF "\`${metric%_bucket}\`" docs/observability.md || fail "$file: metric $metric is not in docs/observability.md"
  done
done

for file in docs/runbooks/Cello*.md; do
  name="$(basename "$file" .md)"
  printf '%s\n' "$alerts" | grep -qx "$name" || fail "docs/runbooks/$(basename "$file"): no such alert"
done

# Relative markdown links, with or without an #anchor, must name an existing file.
for file in docs/runbooks/*.md; do
  for target in $(grep -oE '\]\([^)]+\)' "$file" | sed -e 's/^](//' -e 's/)$//' | grep -vE '^(https?:|#|mailto:)' || true); do
    path="${target%%#*}"
    [ -e "docs/runbooks/$path" ] || fail "$file: link target $target does not exist"
  done
done

if [ "$failures" -gt 0 ]; then
  echo "runbooks-check: $failures failure(s)" >&2
  exit 1
fi
echo "runbooks-check: ok"

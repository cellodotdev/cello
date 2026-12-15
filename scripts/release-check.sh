#!/usr/bin/env bash
# Checks that the repository is ready to be tagged v<version>: the chart carries the version and the upgrade notes
# exist. Collects every problem.
#   release-check.sh <version>   semver without a leading v, e.g. 1.2.0 or 1.2.0-rc.1
set -euo pipefail
cd "$(dirname "$0")/.."

version="${1:-}"
if ! [[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
  echo "release-check: version \"$version\" is not a semver without a leading v (usage: scripts/release-check.sh <version>)" >&2
  exit 1
fi

failures=0
fail() {
  echo "release-check: $*" >&2
  failures=$((failures + 1))
}

for key in version appVersion; do
  got="$(yq ".$key" charts/cello/Chart.yaml)"
  [ "$got" = "$version" ] || fail "charts/cello/Chart.yaml $key is $got, want $version"
done

notes="docs/upgrade-notes/v$version.md"
if [ ! -f "$notes" ]; then
  fail "$notes is missing (copy docs/upgrade-notes/TEMPLATE.md)"
elif grep -q 'vX\.Y\.Z' "$notes"; then
  fail "$notes still contains vX.Y.Z"
fi

if [ "$failures" -gt 0 ]; then
  exit 1
fi
echo "release-check: $version ok"

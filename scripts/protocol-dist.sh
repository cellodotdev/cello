#!/usr/bin/env bash
# Collects the protocol files of a release in .build/protocol: the worker spec and both OpenAPI files, with
# info.version set to the release version.
#   protocol-dist.sh <version>   semver without a leading v, e.g. 1.2.0 or 1.2.0-rc.1
set -euo pipefail
cd "$(dirname "$0")/.."

version="${1:-}"
if ! [[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
  echo "usage: scripts/protocol-dist.sh <semver without a leading v>" >&2
  exit 2
fi

OUT=.build/protocol
rm -rf "$OUT"
mkdir -p "$OUT"
cp docs/protocol/worker-v1.md "$OUT/"

failures=0
for name in worker-v1 orchestrator-v1; do
  src="docs/protocol/$name.openapi.yaml"
  dst="$OUT/$name.openapi.yaml"
  # awk, not yq: yq reformats the whole file.
  awk -v version="$version" '!done && /^  version: / { print "  version: " version; done = 1; next } { print }' "$src" >"$dst"

  got="$(yq '.info.version' "$dst")"
  if [ "$got" != "$version" ]; then
    echo "protocol-dist: $dst has info.version $got, want $version" >&2
    failures=$((failures + 1))
  fi
  changed="$(diff "$src" "$dst" | grep -c '^>' || true)"
  if [ "$changed" -ne 1 ]; then
    echo "protocol-dist: $dst differs from $src in $changed lines, want exactly 1" >&2
    failures=$((failures + 1))
  fi
done

if [ "$failures" -gt 0 ]; then
  exit 1
fi
echo "protocol-dist: $version written to $OUT"

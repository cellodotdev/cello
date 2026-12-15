#!/usr/bin/env bash
# Read-only environment check. Lists every problem at once.
set -euo pipefail

missing=()

if ! docker info >/dev/null 2>&1; then
  missing+=("docker: Docker is not running (start Docker Desktop or OrbStack)")
fi

for tool in go kind kubectl tilt golangci-lint node pnpm helm kubeconform yq promtool actionlint; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    missing+=("$tool: not found (run: mise install)")
    continue
  fi
  case "$tool" in
    go) version="$(go version)" ;;
    kind) version="$(kind version)" ;;
    kubectl) version="$(kubectl version --client 2>/dev/null | head -n1)" ;;
    tilt) version="$(tilt version 2>&1 | head -n1)" ;;
    golangci-lint) version="$(golangci-lint --version | head -n1)" ;;
    node) version="$(node --version)" ;;
    pnpm) version="$(pnpm --version)" ;;
    helm) version="$(helm version --short)" ;;
    kubeconform) version="$(kubeconform -v)" ;;
    yq) version="$(yq --version)" ;;
    promtool) version="$(promtool --version | head -n1)" ;;
    actionlint) version="$(actionlint -version | head -n1)" ;;
  esac
  echo "$tool: $version"
done

if command -v tilt >/dev/null 2>&1; then
  case "$(tilt version 2>&1 | head -n1)" in
    v0.*) ;;
    *) missing+=("tilt: \`tilt\` resolves to a non-Tilt binary (e.g. the Ruby gem shim from rbenv); run \`mise install\` and put mise ahead of rbenv in PATH") ;;
  esac
fi

if mem="$(docker info --format '{{.MemTotal}}' 2>/dev/null)" && [ -n "$mem" ] && [ "$mem" -lt $((8 * 1024 * 1024 * 1024)) ]; then
  echo "warning: Docker has $((mem / 1024 / 1024)) MiB memory; give Docker >=8 GiB memory" >&2
fi

if [ "${#missing[@]}" -gt 0 ]; then
  echo >&2
  echo "doctor: ${#missing[@]} problem(s):" >&2
  printf '  - %s\n' "${missing[@]}" >&2
  exit 1
fi
echo "doctor: ok"

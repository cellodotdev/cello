#!/usr/bin/env bash
# One-time (idempotent) developer setup.
set -euo pipefail
cd "$(dirname "$0")/.."

if ! command -v mise >/dev/null 2>&1; then
  echo "Install mise: brew install mise  (or curl https://mise.run | sh), then re-run"
  exit 1
fi

mise trust --yes
mise install
eval "$(mise env -s bash)"

scripts/doctor.sh
go mod download
make web-install
make cluster-up
make deploy

if [ -z "${MISE_SHELL:-}" ]; then
  echo 'Hint: Add '"'"'eval "$(mise activate zsh)"'"'"' to ~/.zshrc'
fi
echo "Next: make dev  (Tilt UI http://localhost:10352)"

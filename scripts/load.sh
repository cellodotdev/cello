#!/usr/bin/env bash
# Runs the load harness of the run engine and the task queue (internal/app/load_test.go, build tag load).
#   scripts/load.sh load   the fan-out and schedule tests, against a throwaway Postgres unless DATABASE_URL is set
#   scripts/load.sh soak   the 24 hour soak; needs DATABASE_URL, the dedicated staging database
# The harness starts its own engine and reaper: DATABASE_URL must never point at a database that an orchestrator uses.
# CELLO_LOAD_* variables set the workload (docs/performance.md lists them); CELLO_LOAD_REPORT appends the markdown report to a file.
set -euo pipefail
cd "$(dirname "$0")/.."

mode="${1:-load}"
NAME=cello-load
PORT=35434

case "$mode" in
  load)
    if [ -z "${DATABASE_URL:-}" ]; then
      docker rm -f "$NAME" >/dev/null 2>&1 || true
      trap 'docker rm -f "$NAME" >/dev/null 2>&1 || true' EXIT
      docker run -d --rm --name "$NAME" -p "127.0.0.1:$PORT:5432" \
        -e POSTGRES_USER=cello -e POSTGRES_PASSWORD=cello -e POSTGRES_DB=cello \
        postgres:17.5-alpine -c max_connections=200 >/dev/null
      until docker exec "$NAME" pg_isready -U cello -d cello >/dev/null 2>&1; do sleep 1; done
      sleep 2
      export DATABASE_URL="postgres://cello:cello@localhost:$PORT/cello?sslmode=disable"
    fi
    go test -tags load -count=1 -v -timeout 2h -run '^(TestLoadFanOut|TestLoadSchedules)$' ./internal/app/
    ;;
  soak)
    [ -n "${DATABASE_URL:-}" ] || { echo "soak: set DATABASE_URL to the dedicated staging database" >&2; exit 1; }
    CELLO_LOAD_SOAK=1 go test -tags load -count=1 -v -timeout 26h -run '^TestLoadSoak$' ./internal/app/
    ;;
  *)
    echo "usage: scripts/load.sh load|soak" >&2
    exit 2
    ;;
esac

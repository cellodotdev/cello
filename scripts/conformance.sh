#!/usr/bin/env bash
# Builds the conformance images and runs the protocol conformance suite.
#   conformance.sh reference   the SDK-based workers (Go and TypeScript) must pass every scenario
#   conformance.sh negative    each fixture fault must fail exactly the scenario that guards its rule
set -euo pipefail
cd "$(dirname "$0")/.."

mode="${1:-}"
case "$mode" in
reference | negative) ;;
*)
  echo "usage: scripts/conformance.sh <reference|negative>" >&2
  exit 2
  ;;
esac

TAG=conformance-local
ORCHESTRATOR=cello-orchestrator:$TAG
RUNNER=cello-conformance:$TAG
WORKER_GO=cello-conformance-worker-go:$TAG
WORKER_TS=cello-conformance-worker-ts:$TAG

docker build -q -f docker/orchestrator.Dockerfile -t "$ORCHESTRATOR" .
docker build -q -f docker/conformance.Dockerfile -t "$RUNNER" .
docker build -q -f conformance/worker/Dockerfile -t "$WORKER_GO" .
docker build -q -f examples/workers/hello-ts/conformance.Dockerfile -t "$WORKER_TS" examples/workers/hello-ts

# conformance <worker image> [runner flags...]: runs the suite, prints its report and returns its exit code.
conformance() {
  local worker="$1"
  shift
  docker run --rm -v /var/run/docker.sock:/var/run/docker.sock "$RUNNER" \
    --orchestrator-image "$ORCHESTRATOR" --worker-image "$worker" "$@"
}

failures=()

if [ "$mode" = reference ]; then
  for worker in "$WORKER_GO" "$WORKER_TS"; do
    echo "== $worker"
    conformance "$worker" || failures+=("$worker does not pass the suite")
  done
else
  # fault:scenario that must be the only one to fail
  faults=(
    register-no-retry:register
    slow-heartbeat:heartbeat
    plain-fail:non-retryable
    no-reregister:lost-session
    no-drain:drain
    ignore-stop:cancel
  )
  for entry in "${faults[@]}"; do
    fault="${entry%%:*}"
    expected="${entry#*:}"
    echo "== $WORKER_GO with CONFORMANCE_FAULT=$fault (must fail only $expected)"
    status=0
    report="$(conformance "$WORKER_GO" --worker-env "CONFORMANCE_FAULT=$fault")" || status=$?
    echo "$report"
    fails="$(grep '^FAIL ' <<<"$report" || true)"
    if [ "$status" -eq 0 ]; then
      failures+=("$fault: the suite passed")
    elif [ "$(grep -c . <<<"$fails")" -ne 1 ] || [[ "$fails" != "FAIL $expected:"* ]]; then
      failures+=("$fault: expected exactly one failure, in $expected; got: ${fails:-none}")
    fi
  done
fi

if [ "${#failures[@]}" -gt 0 ]; then
  echo >&2
  echo "conformance ($mode): ${#failures[@]} check(s) failed:" >&2
  printf '  %s\n' "${failures[@]}" >&2
  exit 1
fi
echo "conformance ($mode): ok"

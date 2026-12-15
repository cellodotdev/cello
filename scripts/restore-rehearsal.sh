#!/usr/bin/env bash
# Rehearses the restore of docs/runbooks/disaster-recovery.md (Dev, kind) with the orchestrator built from this checkout and
# compares what the orchestrator does with the runbook's "Behaviour after a restore". The log goes to
# .build/rehearsal/restore.log. Needs Docker.
set -euo pipefail
cd "$(dirname "$0")/.."

mkdir -p .build/rehearsal
exec > >(tee .build/rehearsal/restore.log) 2>&1

CLUSTER=cello-restore
KIND_CONFIG=e2e/kind.yaml
IMAGE=cello-orchestrator:restore
KUBECONFIG="$PWD/.build/rehearsal/restore-kubeconfig"
export KUBECONFIG
kc() {
  kubectl --context "kind-$CLUSTER" "$@"
}
# shellcheck source=lib/kind-postgres.sh
. scripts/lib/kind-postgres.sh
# shellcheck source=lib/kind-e2e.sh
. scripts/lib/kind-e2e.sh

failures=0
results=()
expect() { # expect NAME EXPECTED OBSERVED OK
  results+=("| $1 | $2 | $3 |")
  if [ "$4" != true ]; then
    failures=$((failures + 1))
    echo "FAIL: $1: expected $2, observed $3"
  fi
}
step() { echo; echo "== $(date -u +%H:%M:%S) $*"; }
trap 'kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true' EXIT

api() { # api METHOD PATH [BODY]
  curl -fsS -X "$1" -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' ${3:+-d "$3"} "http://localhost:38180$2"
}
run_state() { api GET "/v1/runs/$1" | yq -p=json '.state'; }
worker_ids() { # worker_ids PIPELINE
  api GET '/v1/workers' | PIPELINE="$1" yq -p=json '[.workers[] | select(.scope.namespace == "restore" and .scope.pipeline == strenv(PIPELINE)) | .id] | sort | join(",")'
}
epoch() { yq -n "\"$1\" | to_unix"; }

step "creating the cluster and installing the candidate"
kind_create_cluster &
cluster_pid=$!
e2e_build_images
wait "$cluster_pid"
kind_install_postgres
e2e_load_images
e2e_install_orchestrator e2e/cluster/values.yaml
TOKEN="$(kc -n cello-dev create token developer --audience cello --duration 2h)"

step "starting two runs of ten 20 s tasks"
# `live` keeps its workers across the restore; the workers of `dead` are gone while the orchestrator is down, as after a
# restore into a new cluster.
items='['
for _ in $(seq 1 10); do items+='{"ms":20000},'; done
items="${items%,}]"
kc create namespace restore
for name in live dead; do
  cat <<YAML | kc apply -f -
apiVersion: cello.dev/v1alpha1
kind: Pipeline
metadata:
  name: $name
  namespace: restore
spec:
  stages:
    - name: items
      image: $CELLO_E2E_IMAGE_A
      worker: {replicas: {min: 1, max: 1}}
    - name: work
      image: $CELLO_E2E_IMAGE_A
      fanOut: PerItem
      batchSize: 1
      worker: {replicas: {min: 1, max: 1}, capacity: 2}
YAML
done
trigger() { # trigger PIPELINE
  local deadline=$((SECONDS + 120)) out
  while [ "$SECONDS" -lt "$deadline" ]; do
    if out="$(api POST "/v1/pipelines/restore/$1/runs" "{\"input\":{\"items\":$items}}" 2>/dev/null)"; then
      printf '%s' "$out" | yq -p=json '.id'
      return 0
    fi
    sleep 2
  done
  return 1
}
live_run="$(trigger live)"
dead_run="$(trigger dead)"
for run in "$live_run" "$dead_run"; do
  until [ "$(api GET "/v1/runs/$run" | yq -p=json '.stages[1].tasks.assigned // 0')" -gt 0 ] 2>/dev/null; do sleep 1; done
done
live_before="$(worker_ids live)"
dead_before="$(worker_ids dead)"
echo "runs $live_run and $dead_run have assigned tasks; workers of live: $live_before, of dead: $dead_before"

step "backing up while tasks are assigned"
kc -n cello exec postgres-0 -- pg_dump -Fc -U cello -d cello -f /tmp/cello.dump
echo "the live database holds $(psql_exec -c "SELECT count(*) FROM tasks WHERE state = 'assigned' AND run_id IN ('$live_run', '$dead_run')") assigned tasks and $(psql_exec -c "SELECT count(*) FROM workers WHERE scope_namespace = 'restore'") workers of the pipelines (the dump holds the same)"

step "letting the runs finish"
deadline=$((SECONDS + 300))
until [ "$(run_state "$live_run")" = succeeded ] && [ "$(run_state "$dead_run")" = succeeded ]; do
  [ "$SECONDS" -lt "$deadline" ] || { echo "the runs did not finish"; exit 1; }
  sleep 3
done

step "restoring"
kc -n cello scale deploy/orchestrator --replicas=0
kc -n cello wait --for=delete pod -l app.kubernetes.io/name=orchestrator --timeout=120s || true
# The orchestrator that reconciles the worker Deployments is down, so this holds until it is back.
kc -n restore scale deploy/dead-items deploy/dead-work --replicas=0
kc -n restore wait --for=delete pod -l cello.dev/pipeline=dead --timeout=120s || true
kc -n cello exec postgres-0 -- sh -c 'psql -U cello -d postgres -c "DROP DATABASE cello WITH (FORCE)" -c "CREATE DATABASE cello" &&
  pg_restore -U cello -d cello --no-owner /tmp/cello.dump'
psql_exec -v app=cello_app -v migrator=cello -v schema=public <docs/postgres-roles.sql
echo "the restored database holds the runs as $(psql_exec -c "SELECT string_agg(state, ',') FROM runs WHERE id IN ('$live_run', '$dead_run')")"
kc -n cello scale deploy/orchestrator --replicas=2
until curl -fsS localhost:38180/readyz >/dev/null 2>&1; do sleep 1; done
started="$(date -u +%s)"
echo "ready"

step "checking the behaviour of the runbook"
tf() { [ "$1" = "$2" ] && echo true || echo false; }
for pair in "live:$live_run" "dead:$dead_run"; do
  state="$(run_state "${pair#*:}")"
  expect "Restored run (${pair%%:*})" "running again" "$state" "$(tf "$state" running)"
done
for pair in "live:$live_run" "dead:$dead_run"; do
  run="${pair#*:}"
  deadline=$((SECONDS + 600))
  until [ "$(run_state "$run")" = succeeded ]; do
    [ "$SECONDS" -lt "$deadline" ] || break
    sleep 3
  done
  final="$(run_state "$run")"
  expect "Run after the restore (${pair%%:*})" succeeded "$final" "$(tf "$final" succeeded)"
  reasons="$(api GET "/v1/runs/$run/events?limit=500" | yq -p=json '[.events[] | select(.type == "task_released") | .detail.reason] | unique | join(",")')"
  case "${pair%%:*}" in
    live) want=session_lost ;;
    dead) want=expired ;;
  esac
  expect "Task release (${pair%%:*})" "task_released with reason $want" "reasons: ${reasons:-none}" "$(tf "$reasons" "$want")"
done

# The restored workers of `dead` expire one WORKER_TIMEOUT (15 s here) after the reaper starts, not at the first sweep.
expired_at=""
for pod in $(kc -n cello get pods -l app.kubernetes.io/name=orchestrator -o name); do
  line="$(kc -n cello logs "$pod" 2>/dev/null | grep '"msg":"expired workers"' | head -1 || true)"
  if [ -n "$line" ]; then
    expired_at="$(printf '%s' "$line" | yq -p=json '.time')"
    pod_started="$(kc -n cello get "$pod" -o jsonpath='{.status.containerStatuses[0].state.running.startedAt}')"
    expired_count="$(printf '%s' "$line" | yq -p=json '.count')"
  fi
done
if [ -n "$expired_at" ]; then
  delay=$(($(epoch "$expired_at") - $(epoch "$pod_started")))
  ok=false
  [ "$delay" -ge 15 ] && [ "$delay" -le 45 ] && ok=true
  expect "Restored workers expire" "after about one WORKER_TIMEOUT (15 s) from the leader's start, not at the first sweep" "$expired_count workers expired $delay s after the leader's container started" "$ok"
else
  expect "Restored workers expire" "after about one WORKER_TIMEOUT (15 s) from the leader's start" "no 'expired workers' line" false
fi

# Workers that kept running keep their ids; the replacements of the dead ones register under new ids.
live_after="$(worker_ids live)"
expect "Live workers" "the same ids: their heartbeats refresh the restored rows" "before $live_before, after $live_after" "$(tf "$live_after" "$live_before")"
dead_after="$(worker_ids dead)"
fresh=true
for id in $(printf '%s' "$dead_after" | tr ',' ' '); do
  case ",$dead_before," in *",$id,"*) fresh=false ;; esac
done
[ -n "$dead_after" ] || fresh=false
expect "Replacement workers" "registered under new ids" "after: ${dead_after:-none}" "$fresh"

step "results"
echo "| Check | Expected | Observed |"
echo "| --- | --- | --- |"
printf '%s\n' "${results[@]}"
if [ "$failures" -gt 0 ]; then
  echo "restore-rehearsal: $failures expectation(s) failed"
  e2e_diagnostics || true
  exit 1
fi
echo "restore-rehearsal: ok"

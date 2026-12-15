#!/usr/bin/env bash
# Checks and unit tests the alert rules the chart renders. Collects every failed assertion.
set -euo pipefail
cd "$(dirname "$0")/.."

FIXTURES=charts/cello/tests/alerts
OUT=.build/alerts
DEFAULT="$OUT/default.rules.yaml"
failures=0

fail() {
  echo "alerts-test: $*" >&2
  failures=$((failures + 1))
}

# names_of FILE prints the alert names of a rule file as a JSON list.
names_of() {
  yq -o=json -I0 '[.groups[].rules[] | select(has("alert")) | .alert]' "$1"
}

# groups_of FILE prints [group, [alert names]] pairs as JSON, skipping the group named by $2 (optional).
groups_of() {
  yq -o=json -I0 "[.groups[] | select(.name != \"${2:-}\") | [.name, [.rules[] | select(has(\"alert\")) | .alert]]]" "$1"
}

# rule_field FILE ALERT EXPRESSION prints a yq expression evaluated on one rule.
rule_field() {
  yq ".groups[].rules[] | select(.alert == \"$2\") | $3" "$1"
}

rm -rf "$OUT"
mkdir -p "$OUT"
scripts/alerts-render.sh >"$DEFAULT"
for values in "$FIXTURES"/values/*.yaml; do
  [ -e "$values" ] || continue
  name="$(basename "$values" .yaml)"
  scripts/alerts-render.sh -f "$values" >"$OUT/$name.rules.yaml"
done
cp "$FIXTURES"/*.test.yaml "$OUT"/

[ "$(yq '[.groups[].rules[]] | length' "$DEFAULT")" -gt 0 ] || fail "the default render has no alert rules"

promtool check rules "$OUT"/*.rules.yaml || fail "promtool check rules failed"
promtool test rules "$OUT"/*.test.yaml || fail "promtool test rules failed"

# Every rendered alert has a fixture with a firing and a silent case.
for alert in $(yq '.groups[].rules[] | select(has("alert")) | .alert' "$DEFAULT"); do
  fixture="$FIXTURES/$alert.test.yaml"
  if [ ! -f "$fixture" ]; then
    fail "alert $alert: no fixture file"
    continue
  fi
  firing="$(yq "[.tests[].alert_rule_test[] | select(.alertname == \"$alert\") | select((.exp_alerts | length) > 0)] | length" "$fixture")"
  silent="$(yq "[.tests[].alert_rule_test[] | select(.alertname == \"$alert\") | select((.exp_alerts | length) == 0)] | length" "$fixture")"
  [ "$firing" -gt 0 ] || fail "alert $alert: no firing test case"
  [ "$silent" -gt 0 ] || fail "alert $alert: no silent test case"
done

# Shape of every rule.
base="$(yq '.alerts.runbookBaseUrl' charts/cello/values.yaml)"
for file in "$OUT"/*.rules.yaml; do
  for alert in $(yq '.groups[].rules[] | select(has("alert")) | select(.labels.severity == null or .labels.namespace == null) | .alert' "$file"); do
    fail "alert $alert: labels severity and namespace are required"
  done
  for alert in $(yq '.groups[].rules[] | select(has("alert")) | select(.annotations.summary == null or .annotations.description == null or .annotations.runbook_url == null) | .alert' "$file"); do
    fail "alert $alert: annotations summary, description and runbook_url are required"
  done
  for alert in $(RUNBOOK_BASE="$base" yq '.groups[].rules[] | select(has("alert")) | select(.annotations.runbook_url != strenv(RUNBOOK_BASE) + "/" + .alert + ".md") | .alert' "$file"); do
    fail "alert $alert: runbook_url is not $base/$alert.md"
  done
  if yq '.groups[].rules[] | ([.expr] + (.labels | to_entries | map(.key + "=" + .value))) | .[]' "$file" | grep -Eq 'run_id|task_id|worker_id'; then
    fail "$file: an expression or label contains a run, task or worker id"
  fi
done

# Rendered alerts are documented.
for alert in $(yq '.groups[].rules[] | select(has("alert")) | .alert' "$DEFAULT"); do
  grep -q "^| \`$alert\`" docs/alerts/catalog.md || fail "alert $alert: no row in docs/alerts/catalog.md"
done
# A histogram is documented under its base name; cello_release is a label of the recording rules, not a metric.
for metric in $(yq '.groups[].rules[].expr' "$DEFAULT" | grep -oE '(cello|kube)_[a-z0-9_]+' | grep -vx cello_release | sed -E 's/_(bucket|count)$//' | sort -u); do
  grep -qF "\`$metric\`" docs/observability.md || fail "metric $metric: not in docs/observability.md"
done

# Toggles, each a fresh render compared with the default.
helm template cello charts/cello --namespace cello --set alerts.enabled=false >"$OUT/disabled.yaml"
if yq '.kind' "$OUT/disabled.yaml" | grep -qx PrometheusRule; then
  fail "alerts.enabled=false still renders a PrometheusRule"
fi

scripts/alerts-render.sh --set alerts.groups.database.enabled=false >"$OUT/no-database.rules.yaml"
if yq '.groups[].name' "$OUT/no-database.rules.yaml" | grep -qx cello.database; then
  fail "alerts.groups.database.enabled=false still renders cello.database"
fi
[ "$(groups_of "$OUT/no-database.rules.yaml")" = "$(groups_of "$DEFAULT" cello.database)" ] ||
  fail "alerts.groups.database.enabled=false changed other groups"

scripts/alerts-render.sh --set 'alerts.disabled={CelloDatabasePoolSaturated}' >"$OUT/disabled-alert.rules.yaml"
if names_of "$OUT/disabled-alert.rules.yaml" | grep -q CelloDatabasePoolSaturated; then
  fail "alerts.disabled: CelloDatabasePoolSaturated is still rendered"
fi
[ "$(names_of "$OUT/disabled-alert.rules.yaml")" = "$(yq -o=json -I0 '[.groups[].rules[] | select(has("alert")) | .alert] | del(.[] | select(. == "CelloDatabasePoolSaturated"))' "$DEFAULT")" ] ||
  fail "alerts.disabled: CelloDatabasePoolSaturated changed other alerts"

scripts/alerts-render.sh --set-json alerts.thresholds.CelloDatabasePoolSaturated=0.5 >"$OUT/threshold.rules.yaml"
case "$(rule_field "$OUT/threshold.rules.yaml" CelloDatabasePoolSaturated .expr)" in
  *"> 0.5") ;;
  *) fail "alerts.thresholds.CelloDatabasePoolSaturated=0.5 is not in the expression" ;;
esac

scripts/alerts-render.sh --set alerts.severity.CelloDatabasePoolSaturated=critical >"$OUT/severity.rules.yaml"
[ "$(rule_field "$OUT/severity.rules.yaml" CelloDatabasePoolSaturated .labels.severity)" = critical ] ||
  fail "alerts.severity.CelloDatabasePoolSaturated=critical is not the severity label"

if helm lint charts/cello --set alerts.thresholds.CelloDatabasePoolSaturated=abc >/dev/null 2>&1; then
  fail "helm lint accepted a non-numeric threshold"
fi
if helm lint charts/cello --set alerts.severity.CelloDatabasePoolSaturated=page >/dev/null 2>&1; then
  fail "helm lint accepted the severity page"
fi

# The whole catalog is rendered at default values: the recording rules, then the eight alert groups.
[ "$(yq -o=json -I0 '[.groups[].name]' "$DEFAULT")" = '["cello.slo.records","cello.availability","cello.engine","cello.schedules","cello.runs","cello.queues","cello.workers","cello.database","cello.slo"]' ] ||
  fail "the default render does not have the recording rules and the eight groups in order"
for alert in $(grep -o '^| `Cello[A-Za-z0-9]*`' docs/alerts/catalog.md | tr -d '|` '); do
  names_of "$DEFAULT" | grep -q "\"$alert\"" || fail "alert $alert: in docs/alerts/catalog.md but not rendered at default values"
done

scripts/alerts-render.sh --set alerts.groups.queues.enabled=false >"$OUT/no-queues.rules.yaml"
[ "$(names_of "$OUT/no-queues.rules.yaml")" = "$(yq -o=json -I0 '[.groups[] | select(.name != "cello.queues") | .rules[] | select(has("alert")) | .alert]' "$DEFAULT")" ] ||
  fail "alerts.groups.queues.enabled=false does not remove exactly the queues group"
[ "$(yq '[.groups[] | select(.name == "cello.queues") | .rules[]] | length' "$DEFAULT")" = 4 ] ||
  fail "the queues group does not have its four alerts"

# The objectives: the slo toggle removes the recording rules and the burn rate alerts, and a single burn alert can be left out.
scripts/alerts-render.sh --set alerts.groups.slo.enabled=false >"$OUT/no-slo.rules.yaml"
if yq '.groups[].name' "$OUT/no-slo.rules.yaml" | grep -q '^cello\.slo'; then
  fail "alerts.groups.slo.enabled=false still renders a cello.slo group"
fi
[ "$(names_of "$OUT/no-slo.rules.yaml")" = "$(yq -o=json -I0 '[.groups[] | select(.name != "cello.slo") | .rules[] | select(has("alert")) | .alert]' "$DEFAULT")" ] ||
  fail "alerts.groups.slo.enabled=false changed other alerts"
scripts/alerts-render.sh --set 'alerts.disabled={CelloQueueWaitFastBurn}' >"$OUT/no-queue-wait-fast-burn.rules.yaml"
[ "$(names_of "$OUT/no-queue-wait-fast-burn.rules.yaml")" = "$(yq -o=json -I0 '[.groups[].rules[] | select(has("alert")) | .alert] | del(.[] | select(. == "CelloQueueWaitFastBurn"))' "$DEFAULT")" ] ||
  fail "alerts.disabled: CelloQueueWaitFastBurn does not remove exactly that alert"
[ "$(yq '[.groups[] | select(.name == "cello.slo.records") | .rules[]] | length' "$OUT/no-queue-wait-fast-burn.rules.yaml")" = 18 ] ||
  fail "the recording rules are not 5 windows x 3 objectives plus 3 budgets"
scripts/alerts-render.sh --set-json alerts.slo.targets.scheduleDelay=0.9 >"$OUT/target.rules.yaml"
case "$(rule_field "$OUT/target.rules.yaml" CelloScheduleDelayFastBurn .expr)" in
  *"(6 * (1 - 0.9))"*) ;;
  *) fail "alerts.slo.targets.scheduleDelay=0.9 is not in the burn rate expression" ;;
esac

# Per-pipeline overrides.
P="$OUT/pipelines.rules.yaml"
[ "$(yq '[.groups[].rules[] | select(.alert == "CelloQueueBacklog")] | length' "$P")" = 2 ] ||
  fail "alerts.pipelines: CelloQueueBacklog does not have a generic and a dedicated rule"
case "$(yq '[.groups[].rules[] | select(.alert == "CelloQueueBacklog")] | .[0].expr' "$P")" in
  *'task_name!~"fetch-orders|score-orders"'*) ;;
  *) fail "alerts.pipelines: the generic CelloQueueBacklog rule does not exclude the pipeline's task names" ;;
esac
case "$(yq '[.groups[].rules[] | select(.alert == "CelloQueueBacklog")] | .[1].expr' "$P")" in
  *"> 500") ;;
  *) fail "alerts.pipelines: the dedicated CelloQueueBacklog rule does not end with > 500" ;;
esac

# expect_render_failure ARGS... NEEDLE: the render must fail and its stderr must contain NEEDLE.
expect_render_failure() {
  needle="${!#}"
  if scripts/alerts-render.sh "${@:1:$(($# - 1))}" >/dev/null 2>"$OUT/stderr.txt"; then
    fail "alerts-render.sh $* rendered"
  elif ! grep -qF -- "$needle" "$OUT/stderr.txt"; then
    fail "alerts-render.sh: the error for $1 $2 does not contain $needle"
  fi
}
expect_render_failure --set-json 'alerts.pipelines={"shop/orders":{"disabled":["CelloNope"]}}' CelloNope
expect_render_failure --set-json 'alerts.pipelines={"orders":{}}' '"orders"'
expect_render_failure --set-json 'alerts.pipelines={"shop/orders":{"thresholds":{"CelloQueueBacklog":5}}}' taskNames
expect_render_failure --set-json 'alerts.pipelines={"shop/orders":{"disabled":["CelloEngineErrors"]}}' 'is not per pipeline'
expect_render_failure --set-json 'alerts.pipelines={"shop/orders":{"thresholds":{"CelloPipelineNotAccepted":5}}}' 'has no threshold'

scripts/alerts-render.sh --set-json 'alerts.pipelines={"shop/orders":{}}' >"$OUT/empty-entry.rules.yaml"
diff -q "$DEFAULT" "$OUT/empty-entry.rules.yaml" >/dev/null || fail "an alerts.pipelines entry without overrides changed the rules"

# Coverage of the default render: every alert has a rule test with a firing and a silent case, a runbook with its four
# headings and a runbook_url annotation that points at it.
total=0 no_test=0 no_runbook=0 no_url=0
for alert in $(yq '.groups[].rules[] | select(has("alert")) | .alert' "$DEFAULT"); do
  total=$((total + 1))
  fixture="$FIXTURES/$alert.test.yaml"
  if [ ! -f "$fixture" ] ||
    [ "$(yq "[.tests[].alert_rule_test[] | select(.alertname == \"$alert\") | select((.exp_alerts | length) > 0)] | length" "$fixture")" = 0 ] ||
    [ "$(yq "[.tests[].alert_rule_test[] | select(.alertname == \"$alert\") | select((.exp_alerts | length) == 0)] | length" "$fixture")" = 0 ]; then
    no_test=$((no_test + 1))
  fi
  runbook="docs/runbooks/$alert.md"
  complete=true
  [ -f "$runbook" ] || complete=false
  for heading in Meaning Impact Diagnosis Remediation; do
    grep -qx "## $heading" "$runbook" 2>/dev/null || complete=false
  done
  [ "$complete" = true ] || no_runbook=$((no_runbook + 1))
  url="$(ALERT="$alert" yq '.groups[].rules[] | select(.alert == strenv(ALERT)) | .annotations.runbook_url' "$DEFAULT")"
  case "$url" in
    "$base/$alert.md") ;;
    *) no_url=$((no_url + 1)) ;;
  esac
done
echo "alert coverage: $total alerts, $no_test without a rule test, $no_runbook without a runbook, $no_url without runbook_url"
[ $((no_test + no_runbook + no_url)) = 0 ] || fail "alert coverage is incomplete"

if [ "$failures" -gt 0 ]; then
  echo "alerts-test: $failures failure(s)" >&2
  exit 1
fi
echo "alerts-test: ok"

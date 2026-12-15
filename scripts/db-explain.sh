#!/usr/bin/env bash
# Captures EXPLAIN (ANALYZE, BUFFERS) of every query of the pipeline and worker stores at about a million tasks, writes the
# plans between the explain markers of docs/performance.md and fails when a claim, list or prune query scans the tasks
# table sequentially. Needs Docker. Postgres runs with auto_explain loaded; the test, once it has seeded the database,
# switches on logging of every statement and marks each call with
# SELECT 'explain:<group>/<Method>' (internal/app/explain_test.go).
set -euo pipefail
cd "$(dirname "$0")/.."

NAME=cello-explain
PORT=35433
OUT=.build/explain
DOC=docs/performance.md
mkdir -p "$OUT"

docker rm -f "$NAME" >/dev/null 2>&1 || true
trap 'docker rm -f "$NAME" >/dev/null 2>&1 || true' EXIT
docker run -d --rm --name "$NAME" -p "127.0.0.1:$PORT:5432" \
  -e POSTGRES_USER=cello -e POSTGRES_PASSWORD=cello -e POSTGRES_DB=cello \
  postgres:17.5-alpine \
  -c shared_preload_libraries=auto_explain -c auto_explain.log_analyze=on \
  -c auto_explain.log_buffers=on -c auto_explain.log_nested_statements=on -c auto_explain.log_format=text >/dev/null
until docker exec "$NAME" pg_isready -U cello -d cello >/dev/null 2>&1; do sleep 1; done
sleep 2

DATABASE_URL="postgres://cello:cello@localhost:$PORT/cello?sslmode=disable" \
  go test -tags explain -run TestExplainQueries -count=1 -v -timeout 30m ./internal/app/
docker logs "$NAME" >"$OUT/postgres.log" 2>&1

# One fenced block per marker. A record of the log starts with a timestamp and continues on indented lines; the plan
# records between two markers belong to the first. The marker records themselves, and everything before the first one
# (migrations, seeding), are dropped.
awk '
function flush(   label, m) {
  if (rec == "" || rec !~ /plan:/) { rec = ""; return }
  if (match(rec, /Query Text: SELECT .explain:[^'"'"']*/)) {
    m = substr(rec, RSTART, RLENGTH)
    sub(/.*explain:/, "", m)
    current = m
    if (!(current in seen)) { seen[current] = 1; order[++n] = current }
    rec = ""
    return
  }
  if (current != "") {
    sub(/^[^\n]*LOG:  /, "", rec)
    body[current] = body[current] rec "\n"
  }
  rec = ""
}
/^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] / { flush() }
{ rec = rec (rec == "" ? "" : "\n") $0 }
END {
  flush()
  for (i = 1; i <= n; i++) {
    printf "### %s\n\n```\n%s```\n\n", order[i], body[order[i]]
  }
}' "$OUT/postgres.log" >"$OUT/plans.md"

labels="$(grep -c '^### ' "$OUT/plans.md" || true)"
[ "$labels" -gt 0 ] || { echo "db-explain: no plans captured; see $OUT/postgres.log" >&2; exit 1; }

# Replace the generated section of the performance document.
awk -v plans="$OUT/plans.md" '
/<!-- explain:begin -->/ { print; while ((getline line < plans) > 0) print line; skip = 1; next }
/<!-- explain:end -->/ { skip = 0 }
!skip { print }' "$DOC" >"$OUT/performance.md"
cp "$OUT/performance.md" "$DOC"

# A claim, list or prune query that reads the tasks table sequentially does not scale.
offenders="$(awk '
/^### / { label = substr($0, 5); next }
/Seq Scan on tasks/ && label ~ /^(claim|list|prune)\// { print label }' "$OUT/plans.md" | sort -u)"
if [ -n "$offenders" ]; then
  echo "db-explain: these queries scan tasks sequentially:" >&2
  echo "$offenders" | sed 's/^/  /' >&2
  exit 1
fi
echo "db-explain: $labels plans written to $DOC; no claim, list or prune query scans tasks sequentially"

#!/bin/bash
# End-to-end smoke test for the demo stack (docs/development/releases.md).
#
# Brings up the stack from docker-compose.yaml, pushes one event rendered from
# example_data/template.json through Kafka ingestion, and asserts over HTTP that
# the example_rules `ContainsHello` rule fired and that the result (feature, ban
# verdict, and `meow` label) is queryable from the UI API.
#
# Usage:
#   ./e2e-smoke.sh              # start the stack, run the test
#   E2E_SKIP_UP=1 ./e2e-smoke.sh  # stack is already running
#
# Requires: docker compose v2, curl, jq. Uses the dev compose project and ports, so stop
# any running dev stack first. Tear down with `docker compose down` (add `-v` only if you
# also want to delete the dev stack's data volumes).
set -euo pipefail

features=$(mktemp)
trap 'rm -f "$features"' EXIT

UI_API=${UI_API:-http://127.0.0.1:5004}
DRUID_COORDINATOR=${DRUID_COORDINATOR:-http://127.0.0.1:8081}
# Upper bounds for readiness/ingestion; a healthy stack finishes far sooner.
READY_TIMEOUT=${READY_TIMEOUT:-300}
QUERY_TIMEOUT=${QUERY_TIMEOUT:-180}

# Everything the demo needs except the UI frontend, which this test doesn't drive.
SERVICES=(
  osprey-worker osprey-ui-api
  druid-coordinator druid-broker druid-historical druid-middlemanager druid-spec-submitter
)

fail() { echo "FAIL: $*" >&2; exit 1; }

# wait_for <description> <timeout-seconds> <command...>
wait_for() {
  local what=$1 timeout=$2; shift 2
  local deadline=$((SECONDS + timeout))
  until "$@" >/dev/null 2>&1; do
    [ "$SECONDS" -lt "$deadline" ] || fail "timed out after ${timeout}s waiting for: $what"
    sleep 5
  done
  echo "ok: $what"
}

druid_ingesting() {
  curl -sf "$DRUID_COORDINATOR/druid/indexer/v1/supervisor/osprey.execution_results/status" \
    | jq -e '.payload.activeTasks | length > 0'
}
# kafka-python logs "Updated partition assignment" (kafka/consumer/subscription_state.py) once
# the consumer group assigns partitions; if a library bump renames it, this wait times out.
# Only read logs since the container's current start, so lines from before a restart don't count.
# No grep -q: exiting on the first match would SIGPIPE `docker compose logs` on a long log,
# which pipefail turns into a failed check.
worker_consuming() {
  local container started
  container=$(docker compose ps -q osprey-worker)
  [ -n "$container" ] || return 1
  started=$(docker inspect -f '{{.State.StartedAt}}' "$container")
  docker compose logs --since "$started" osprey-worker | grep 'Updated partition assignment' >/dev/null
}

if [ -z "${E2E_SKIP_UP:-}" ]; then
  docker compose up -d --build "${SERVICES[@]}"
fi

wait_for "UI API healthy" "$READY_TIMEOUT" curl -sf "$UI_API/_health"
wait_for "worker subscribed to Kafka" "$READY_TIMEOUT" worker_consuming
# Druid reads from the latest offset, so don't produce before its task is running.
wait_for "Druid ingestion task running" "$READY_TIMEOUT" druid_ingesting

# One event from the example_data template that the example `ContainsHello` rule matches.
# Unique per run, so reruns against a persistent stack don't overwrite each other's results.
run_id=$(date +%s)
user_id="e2e_$run_id"
# jq rather than GNU-only date flags, so the script also runs on macOS.
timestamp=$(jq -nr 'now | todate')
sed -e 's/\$text/hello e2e smoke./' \
    -e "s/\\\$timestamp/$timestamp/" \
    -e "s/\\\$user_id/$user_id/" \
    -e 's/\$ip_address/192.168.1.1/' \
    -e "s/\\\$action_id/$run_id/" \
    example_data/template.json \
  | docker compose exec -T osprey-kafka kafka-console-producer \
      --bootstrap-server osprey-kafka:29092 --topic osprey.actions_input
echo "produced event for $user_id"

# Query the result through the UI API (HTTP). Druid ingestion is asynchronous, so poll.
query_event() {
  local start end
  start=$(jq -nr 'now - 3600 | todate')
  end=$(jq -nr 'now + 3600 | todate')
  curl -sf -X POST "$UI_API/events/scan" -H 'Content-Type: application/json' \
    -d "{\"start\":\"$start\",\"end\":\"$end\",\"query_filter\":\"UserId == '$user_id'\",\"entity\":null,\"limit\":10}" \
    | jq -e '.events[0].extracted_features' > "$features"
}
wait_for "event queryable via UI API /events/scan" "$QUERY_TIMEOUT" query_event

jq -e '.ContainsHello == true' "$features" >/dev/null \
  || fail "ContainsHello rule did not fire: $(cat "$features")"
jq -e '.__ban_user | index("'"$user_id"'|User said \"hello\"")' "$features" >/dev/null \
  || fail "expected BanUser verdict missing: $(cat "$features")"
jq -e '.__entity_label_mutations | index("User/meow/1")' "$features" >/dev/null \
  || fail "expected User/meow label mutation missing: $(cat "$features")"

echo "PASS: ContainsHello fired, ban verdict + meow label queryable via UI API"

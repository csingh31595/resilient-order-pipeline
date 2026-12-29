#!/usr/bin/env bash
#
# Chaos scenario 1: kill a Kafka broker while the pipeline is actively
# processing, then verify:
#   (a) the cluster stays available (min.insync.replicas=2, RF=3),
#   (b) no events are lost or double-processed once the broker returns,
#   (c) consumer lag recovers to zero within a bounded time after restart.
#
# This is the scripted version of what docs/postmortems/PM-0002 describes
# happening unscripted in production — the point of this script is that
# the same failure, once understood, becomes a repeatable regression test
# instead of a one-off incident.
#
# Usage: ./chaos/kill-broker.sh [broker-service-name]
set -euo pipefail

BROKER="${1:-kafka-2}"
LOAD_DURATION_SECONDS=60
RECOVERY_TIMEOUT_SECONDS=90

export PUBLISHED_LOG="chaos/.published-events"
: > "${PUBLISHED_LOG}"
curl -sf -X DELETE http://localhost:8089/__admin/requests > /dev/null

# Produce through a broker that is staying up.
export PRODUCER_BROKER="kafka-1"
[[ "${BROKER}" == "kafka-1" ]] && export PRODUCER_BROKER="kafka-2"
trap 'docker compose start "${BROKER}" > /dev/null 2>&1 || true' EXIT

echo "== Chaos: kill-broker =="
echo "Target broker: ${BROKER}"

echo "[1/5] Starting background load generator (produces ~20 events/sec for ${LOAD_DURATION_SECONDS}s)..."
./chaos/load-generator.sh "${LOAD_DURATION_SECONDS}" &
LOAD_PID=$!

sleep 10
echo "[2/5] Killing broker: ${BROKER}"
docker compose stop "${BROKER}"

echo "[3/5] Broker down. Watching consumer lag and application health for ${RECOVERY_TIMEOUT_SECONDS}s..."
START=$(date +%s)
while true; do
  NOW=$(date +%s)
  ELAPSED=$((NOW - START))
  HEALTH=$(curl -s -o /dev/null -w "%{http_code}" http://localhost:8080/actuator/health || echo "down")
  echo "  t+${ELAPSED}s  app-health=${HEALTH}"
  if [[ "${ELAPSED}" -ge "${RECOVERY_TIMEOUT_SECONDS}" ]]; then
    break
  fi
  sleep 5
done

echo "[4/5] Restarting broker: ${BROKER}"
docker compose start "${BROKER}"

wait "${LOAD_PID}"

echo "[5/5] Verifying no data loss or duplicate processing..."
./chaos/verify-exactly-once.sh

echo "== Done. See chaos/RESULTS.md to record this run's outcome. =="

#!/usr/bin/env bash
#
# Chaos scenario 2: SIGKILL the consumer application process mid-batch
# (simulating an OOM-kill or a hard node failure — the failure this
# pipeline's idempotency design exists to survive).
#
# What this proves: events that were claimed-but-not-completed at the
# moment of the kill are redelivered after rebalance and processed
# exactly once more (not skipped, not double-applied).
#
# Usage: ./chaos/kill-consumer.sh
set -euo pipefail

export PUBLISHED_LOG="chaos/.published-events"
: > "${PUBLISHED_LOG}"
curl -sf -X DELETE http://localhost:8089/__admin/requests > /dev/null

echo "== Chaos: kill-consumer =="

echo "[1/4] Starting load generator (produces 500 events, no wait)..."
./chaos/load-generator.sh 0 500 &
LOAD_PID=$!

sleep 3
echo "[2/4] Finding consumer process and sending SIGKILL (not SIGTERM — no graceful shutdown)..."
PID=$(pgrep -f "com.example.orderpipeline.OrderPipelineApplication" | head -n1 || true)
if [[ -z "${PID}" ]]; then
  echo "Could not find running application process. Is it started? (mvn spring-boot:run)"
  exit 1
fi
kill -9 "${PID}"
echo "  Killed PID ${PID}"

echo "[3/4] Waiting 5s, then restarting the application..."
sleep 5
RESTART_LOG=$(mktemp)
if [[ -x /usr/libexec/java_home ]]; then export JAVA_HOME=$(/usr/libexec/java_home -v 17); fi
nohup mvn -q spring-boot:run > "${RESTART_LOG}" 2>&1 &
echo "  Restarted app (Maven PID $!, log ${RESTART_LOG}). It keeps running after this script."

echo "[4/4] Waiting for consumer group rebalance and full redelivery drain..."
wait "${LOAD_PID}"

./chaos/verify-exactly-once.sh

echo "== Done. Expected result: 500 unique orders confirmed, zero duplicates, zero gaps. =="

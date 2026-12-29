#!/usr/bin/env bash
#
# Chaos scenario 3: make the downstream partner service start returning
# 503s (via the WireMock stub) and verify the circuit breaker:
#   (a) opens after the configured failure-rate threshold (50% of last 20
#       calls, per application.yml),
#   (b) stops hammering the degraded partner while open (protecting it,
#       and protecting this service's own thread pool),
#   (c) probes with limited calls in half-open state and closes again once
#       the partner recovers.
#
# This is the scripted reproduction of the exact failure mode described
# in ADR-0004 and docs/postmortems/PM-0002 ("the GDS partner outage that
# became our outage").
#
# Usage: ./chaos/degrade-partner.sh
set -euo pipefail

WIREMOCK_URL="http://localhost:8089"
ACTUATOR_URL="http://localhost:8080/actuator/circuitbreakers"
FAULT_ID="0b6f4c1e-5a2d-4c1b-9a3e-2f7d8e6c4b10"

# Prints the state of every partner's breaker (breakers appear on first use).
states() {
  curl -s "${ACTUATOR_URL}" | python3 -I -c 'import json,sys
b = json.load(sys.stdin)["circuitBreakers"]
print(" ".join(k + "=" + v["state"] for k, v in sorted(b.items())) or "(no breakers yet)")'
}

HEALTHY_LOG="chaos/.published-events"
DEGRADED_LOG="chaos/.published-degraded"
: > "${HEALTHY_LOG}"
: > "${DEGRADED_LOG}"
curl -sf -X DELETE "${WIREMOCK_URL}/__admin/requests" > /dev/null

echo "== Chaos: degrade-partner =="

echo "[1/4] Breaker states before the fault:"
states

echo "[2/4] Enabling degraded partner stub (returns 503)..."
restore() { curl -s -X DELETE "${WIREMOCK_URL}/__admin/mappings/${FAULT_ID}" > /dev/null || true; }
trap restore EXIT
curl -sf -X POST "${WIREMOCK_URL}/__admin/mappings" \
  -H "Content-Type: application/json" \
  -d @chaos/wiremock-faults/partner-degraded.json > /dev/null

echo "[3/4] 30s of load on the degraded partner and a healthy one, polling breakers..."
PUBLISHED_LOG="${DEGRADED_LOG}" ./chaos/load-generator.sh 30 --partner partner-degraded &
DEGRADED_PID=$!
PUBLISHED_LOG="${HEALTHY_LOG}" ./chaos/load-generator.sh 30 &
HEALTHY_PID=$!

for i in $(seq 1 6); do
  sleep 5
  echo "  t+$((i * 5))s  $(states)"
done
wait "${DEGRADED_PID}"
wait "${HEALTHY_PID}"

echo "[4/4] Restoring the partner, then checking every event was confirmed..."
restore
echo "  healthy partner:"
PUBLISHED_LOG="${HEALTHY_LOG}" ./chaos/verify-exactly-once.sh
echo "  degraded partner:"
PUBLISHED_LOG="${DEGRADED_LOG}" ./chaos/verify-exactly-once.sh
echo "  final: $(states)"

echo "== Done. Expected: only partner-degraded opens; healthy-partner stays CLOSED. =="

#!/usr/bin/env bash
#
# Publishes synthetic OrderEvent records to the order-events topic (about
# 20/sec) through the console producer inside a Kafka container. Not a
# performance test tool.
#
# Usage: ./chaos/load-generator.sh <duration_seconds> [count] [--partner id]
# A count above 0 takes precedence over the duration.
# Published eventIds are appended to $PUBLISHED_LOG for verify-exactly-once.sh.
set -euo pipefail

DURATION="${1:-30}"; shift || true
COUNT=0
PARTNER="healthy-partner"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --partner) PARTNER="$2"; shift 2 ;;
    *) COUNT="$1"; shift ;;
  esac
done
PRODUCER_BROKER="${PRODUCER_BROKER:-kafka-1}"
PUBLISHED_LOG="${PUBLISHED_LOG:-chaos/.published-events}"

echo "  [load-generator] duration=${DURATION}s count=${COUNT} partner=${PARTNER}" >&2

generate() {
  local i=0 start id
  start=$(date +%s)
  while true; do
    if [[ "${COUNT}" -gt 0 ]]; then
      [[ "${i}" -lt "${COUNT}" ]] || break
    else
      [[ $(($(date +%s) - start)) -lt "${DURATION}" ]] || break
    fi
    id="chaos-$(uuidgen)"
    echo "${id}" >> "${PUBLISHED_LOG}"
    printf '{"eventId":"%s","orderId":"order-%s","partnerId":"%s","type":"BOOKING_CREATED","amount":100.00,"currency":"USD","occurredAt":"%s","attempt":0}\n' \
      "${id}" "${i}" "${PARTNER}" "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    i=$((i + 1))
    sleep 0.05
  done
  echo "  [load-generator] generated ${i} events" >&2
}

generate | docker compose exec -T "${PRODUCER_BROKER}" kafka-console-producer \
  --bootstrap-server kafka-1:29092,kafka-2:29093,kafka-3:29094 \
  --topic order-events --producer-property acks=all

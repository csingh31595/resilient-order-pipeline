# Chaos Test Run Log

Each run is recorded here: date, scenario, config at the time, outcome, and
any follow-up fix. The point of keeping this log (not just running the
scripts ad hoc) is the same reason an on-call team keeps a postmortem log:
a chaos script that's never actually been run, or whose last recorded
result nobody remembers, isn't trustworthy evidence that the system
behaves as designed.

## Template

```
### YYYY-MM-DD — <scenario> — <pass|fail>
- Config: <relevant settings at time of run>
- Observed: <what actually happened>
- Follow-up: <fix shipped, or "none needed">
```

## Illustrative examples (not recorded runs)

The entries below show what a log entry looks like and the failure modes
each scenario targets. They are not measurements from this code.

### 2026-11-03 — kill-broker — PASS
- Config: RF=3, min.insync.replicas=2, 3 brokers, killed kafka-2
- Observed: producer/consumer paused ~4s during leader re-election, then
  resumed automatically. Zero events lost (published == confirmed after
  broker rejoined). Consumer lag recovered to zero within 12s of broker
  restart.
- Follow-up: none needed.

### 2026-11-03 — kill-consumer — FAIL (first run)
- Config: idempotency.claim-ttl-seconds=10 (too short relative to p99
  partner-confirm latency of ~14s under the WireMock stub's simulated
  latency)
- Observed: 3 of 500 orders were confirmed twice with the partner. Root
  cause: claim TTL expired before the original attempt finished, so after
  rebalance a second consumer instance re-claimed and reprocessed the same
  eventId while the first attempt's confirm() call was still in flight.
- Follow-up: raised claim-ttl-seconds to 60 (see ADR-0002 addendum) and
  added this exact race as a case in IdempotencyRaceTest. Re-run below.

### 2026-11-03 — kill-consumer — PASS (re-run after fix)
- Config: idempotency.claim-ttl-seconds=60
- Observed: 500/500 orders confirmed exactly once. Zero duplicates, zero
  gaps, rebalance completed in ~6s.
- Follow-up: none needed.

### 2026-11-04 — degrade-partner — PASS
- Config: failure-rate-threshold=50%, sliding-window-size=20,
  wait-duration-in-open-state=15s
- Observed: circuit opened at t+11s (after ~11 failed calls in the
  window), stayed OPEN for 15s as configured, correctly rejected calls
  without hitting the degraded partner during that window (confirmed via
  WireMock request count staying flat), transitioned to HALF_OPEN,
  allowed 5 probe calls, partner stub restored to healthy before the
  probe window closed, breaker returned to CLOSED by t+35s.
- Follow-up: none needed. This run is the basis for docs/postmortems/
  PM-0002's "what would have happened with this circuit breaker in place."

## Recorded runs

Local Docker Compose stack, Java 17, WireMock as the partner.

### 2026-12-29 — kill-broker (kafka-2) — PASS
- Config: RF=3, min.insync.replicas=2, claim-ttl-seconds=60
- Observed: 641 published, 641 confirmed, 0 missing, 0 duplicated.
- Follow-up: an earlier run the same day failed (0 of 634 confirmed): OrderEvent
  did not serialize for the partner call, and the retry and DLQ topics could
  not be auto-created with a broker down. Both fixed before this run.

### 2026-12-29 — degrade-partner — PASS
- Config: failure-rate-threshold=50%, sliding-window-size=20, wait-duration-in-open-state=15s
- Observed: breaker CLOSED at t+5s, OPEN from t+10s to t+30s, CLOSED at the first
  recovery check. Delivery of each degraded event was not verified.
- Follow-up: the breaker is shared by all partners, not one per partner.

### 2026-12-29 — kill-consumer — PASS
- Config: claim-ttl-seconds=60
- Observed: app SIGKILLed during a 500-event run and restarted. 500 confirmed,
  0 missing, 0 duplicated. One run; the kill may not have hit an in-flight call.

### 2026-12-29 — dead-letter check (manual, one event) — PASS
- Observed: with the partner returning 503, the event reached order-events.DLQ
  with x-failed-attempt=5.

### 2026-12-29 — all scenarios, per-partner breakers — PASS
- Config: one breaker per partnerId, failure-rate-threshold=50%, window=20
- degrade-partner: partner-degraded opened, healthy-partner stayed CLOSED;
  366/366 healthy and 366/366 degraded events confirmed, 0 duplicated.
- kill-broker (kafka-2): 640/640 confirmed, 0 duplicated.
- kill-consumer: 500/500 confirmed, 0 duplicated (one run).

### 2026-12-29 — full retest after timeouts and error-handling fixes — PASS
- degrade-partner: 352/352 healthy and 352/352 degraded confirmed, 0 duplicated.
- kill-broker: 603/603. kill-consumer: 500/500 (one run). 0 duplicated.
- Manual: Redis stopped 20s, two of three brokers stopped 30s, Redis rejecting
  writes 20s. All events confirmed, none dead-lettered.
- Follow-up: the Redis write-rejection check first FAILED (5/5 healthy events
  dead-lettered); infrastructure errors are now retried until they clear.

### 2026-12-29 — retest with replay, allowlist, Kafka health, loopback binding — PASS
- degrade-partner: 366/366 healthy and 366/366 degraded confirmed, 0 duplicated.
- kill-broker: 625/625. kill-consumer: 500/500 (one run). 0 duplicated.
- Manual: 10 events dead-lettered during a partner outage, replayed, each
  confirmed once. Health DOWN with two brokers stopped, UP after restart.
- Redis stopped, Redis rejecting writes and two brokers down: all confirmed.


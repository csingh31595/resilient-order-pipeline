# Design: Resilient Order/Booking Pipeline

## Context

This models the shape of a real high-volume booking/payment/protection
pipeline: events flow from upstream systems (booking created, payment
authorized, protection attached) through Kafka to a set of consumers that
confirm each event with one of several external partner systems, at a
scale where availability and correctness both matter — duplicate payment
confirmations and silently dropped bookings are both unacceptable.

The driving constraints, in priority order:

1. **No duplicate side effects.** A payment must never be captured twice
   because of redelivery.
2. **No silent data loss.** A failed event must end up somewhere a human
   or an automated process can act on it — never vanish.
3. **A degraded partner must not take down the whole pipeline.** With
   ~15 independent partner integrations sharing the platform, one slow
   or down partner is a near-certainty at any given time, not an edge
   case.
4. **Throughput and simplicity** matter, but only after 1–3 are satisfied.

## Architecture

```
                ┌─────────────┐        ┌──────────────────┐
 upstream  ───► │ order-events│ ───►   │  OrderEventConsumer│
 systems        │   (topic)   │        └─────────┬─────────┘
                └─────────────┘                  │
                                                  ▼
                                    ┌─────────────────────────┐
                                    │  IdempotencyStore (Redis) │
                                    │  tryClaim / markCompleted │
                                    └─────────────┬─────────────┘
                                                  │ claimed
                                                  ▼
                                    ┌─────────────────────────┐
                                    │  OrderProcessingService   │
                                    └─────────────┬─────────────┘
                                                  │
                                                  ▼
                                    ┌─────────────────────────┐
                                    │  PartnerServiceClient     │
                                    │  (circuit breaker + retry)│
                                    └──────┬──────────┬─────────┘
                                 success   │          │ exhausted retries
                                           ▼          ▼
                                     ack + commit   order-events.DLQ
```

See `docs/adr/` for the individual decisions behind each box in this
diagram, and `docs/postmortems/` for two illustrative incidents showing what
goes wrong without them.

## Key design decisions (index)

| ADR | Decision | Why it matters |
|---|---|---|
| [0001](adr/0001-manual-offset-commit.md) | Manual offset commit, ack after completion | Prevents silent data loss on crash mid-processing |
| [0002](adr/0002-idempotency-via-redis-claim.md) | Idempotency via Redis claim+complete, not Kafka transactions alone | Exactly-once *effects*, not just exactly-once *delivery* |
| [0003](adr/0003-retry-topic-not-blocking-retry.md) | Retry via side topic, not in-partition blocking retry | One poison-pill event can't stall unrelated orders |
| [0004](adr/0004-circuit-breaker-per-partner.md) | Circuit breaker per partner, not global | A degraded partner can't cascade into the others |
| [0005](adr/0005-claim-ttl-sizing.md) | Claim TTL sizing policy | Too-short TTL silently reintroduces duplicate processing (see RESULTS.md) |
| [0006](adr/0006-dlq-not-retry-forever.md) | Bounded retries + DLQ, not infinite retry | Keeps lag bounded and surfaces failures to humans |
| [0007](adr/0007-ack-on-failure-path-too.md) | Ack even on terminal failure (after DLQ send) | Partition never blocks on one bad event |
| [0008](adr/0008-three-broker-cluster.md) | 3-broker cluster, RF=3, min-isr=2 in all environments including local dev | So chaos tests exercise the real HA posture, not a single-node simplification |

## What I'd do differently at scale

At the scale described in the ADRs (millions of transactions, 15+
partners), a few things in this project would need to change for a real
production deployment:

- **Idempotency store would need partitioning/sharding** — a single Redis
  instance becomes a bottleneck and a single point of failure well before
  this traffic level; Redis Cluster or a dedicated dedup service backed by
  a partitioned key-value store would replace it.
- **Retry delay is basic** — the retry consumer backs off by pausing, so a
  long wait can hold up shorter ones behind it. Production would want tiered
  retry topics or a scheduled-redelivery service.
- **Breaker thresholds should differ by partner** — each `partnerId` already
  has its own breaker, but they all share one config. A payment partner's
  failure budget is not the same as a non-critical metadata partner's.
- **DLQ replay needs operator tooling** — `POST /actuator/dlqreplay` resends
  dead-lettered events in bulk. Production would want to inspect, fix and
  select events, with authentication.

## How I'd roll this out to a team

(This section exists because the pattern here — idempotency store,
per-partner circuit breakers, bounded retry — isn't something you flip on
everywhere at once safely.)

1. **Land the idempotency store and manual-ack pattern first**, behind a
   feature flag, on the lowest-risk event type. Verify with the chaos
   suite in a staging environment before touching payment-critical flows.
2. **Pair on the first circuit-breaker integration** with whoever owns the
   most frequently-degraded partner integration — they have the most
   context on realistic failure thresholds, and this makes the first
   rollout immediately useful rather than theoretical.
3. **Add the chaos scripts to the on-call runbook**, not just CI — on-call
   engineers should be able to run `degrade-partner.sh` against staging
   during a real partner incident to confirm the breaker is behaving as
   expected, rather than guessing from dashboards alone.
4. **Review ADRs in architecture review before merging the pattern into a
   second service** — the goal is a team-wide convention (same claim-TTL
   sizing method, same DLQ schema), not five slightly different
   reinventions of the same idea across services.

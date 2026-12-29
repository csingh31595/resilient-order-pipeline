# ADR-0003: Retries via a side topic with backoff, not blocking in-partition retry

**Status:** Accepted
**Date:** 2026-10-05

## Context

A naive retry implementation retries a failed message in a loop inside
the listener before returning, or relies on the container's blocking
retry interceptor. Either way, the consumer thread is stuck on that one
message — and because Kafka delivers messages from a partition in order
to a single consumer thread, every other message behind the failing one
in that partition queues up and waits too. One slow partner (one bad
`orderId`) can stall processing for every unrelated order sharing that
partition.

## Decision

On failure, release the idempotency claim and republish the event (with
an incremented `attempt` counter) to a separate `order-events.retry`
topic rather than retrying in place. The original partition is freed
immediately to continue processing unrelated events. A dedicated
retry-topic consumer (simplified in this project; see DESIGN.md "what I'd
do differently at scale" for the production-grade delayed-redelivery
version) re-attempts with exponential backoff.

## Alternatives considered

- **Blocking retry in the listener (rejected):** simplest to write, but
  directly causes head-of-line blocking, which is unacceptable at the
  throughput this pipeline is designed for.
- **Increase partition count so one bad event affects fewer others
  (rejected as a substitute, used as a complementary tuning lever):**
  helps reduce blast radius but doesn't eliminate the underlying problem,
  and partition count is expensive to change later (requires careful
  key-based repartitioning to avoid breaking ordering guarantees other
  consumers depend on).
- **Pause and rewind the partition on failure (rejected):** technically
  possible via manual seek, but reintroduces blocking behavior for the
  whole partition and is far more complex to reason about than a
  dedicated retry topic.

## Consequences

- Strict per-`orderId` ordering is no longer guaranteed across a
  retry: a later event for the same order (arriving on the main topic)
  could be processed before an earlier event's retry completes. Nothing in
  this service detects or prevents that: the idempotency store only stops
  repeats of the same `eventId`. Correct handling would depend on the
  partner rejecting stale updates, or on a version check not built here.
- Requires monitoring the retry topic's own lag as a first-class signal,
  not just the main topic's lag.

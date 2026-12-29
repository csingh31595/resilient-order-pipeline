# ADR-0002: Idempotency via Redis claim-and-complete, not Kafka EOS alone

**Status:** Accepted
**Date:** 2026-10-02

## Context

Given ADR-0001's decision to ack only after completion, every event will
occasionally be redelivered (consumer crash, rebalance, slow commit). The
side effect of processing — an HTTP call to a partner system that
confirms a booking/payment — is not itself idempotent at the partner API
level (not all 15 partner integrations guarantee idempotent confirms on
their end, and we can't require that of every partner).

We need an idempotency mechanism that lives in *our* service, independent
of whether a given partner's API happens to be safely retryable.

## Decision

Each event carries a stable `eventId` (an idempotency key, not the same
as the Kafka offset — offsets are not stable across rebalances or
compaction). Before processing, the consumer calls
`IdempotencyStore.tryClaim(eventId)`, implemented as an atomic
`SETNX`-style Redis operation with a TTL. Only the caller that wins the
claim proceeds. After successful processing, `markCompleted(eventId)` is
called, which is checked (and takes precedence over the claim) on every
future delivery of that same `eventId`.

## Alternatives considered

- **Rely on Kafka producer idempotence only (rejected as insufficient):**
  producer idempotence (`enable.idempotence=true`, which we also use —
  see KafkaConfig) prevents the *producer* from writing duplicate records
  due to its own retries. It does nothing about a *consumer* processing
  the same (correctly, singly-written) record twice after a crash and
  redelivery. These are two different duplication sources; we need both
  defenses.
- **Database unique constraint on orderId+eventType (considered,
  partially complementary):** a unique constraint at the persistence
  layer is a good defense-in-depth, but by itself it fires *after* the
  partner call has already been made — too late to prevent a duplicate
  payment capture against an external system. The Redis claim has to
  happen *before* the side-effecting call.
- **In-memory local cache per consumer instance (rejected):** doesn't
  survive the instance crashing, which is exactly the scenario we're
  defending against; also doesn't work across the multiple consumer
  instances in a consumer group.

## Consequences

- Adds a hard dependency on Redis availability for the hot path; Redis
  going down fails closed (claims can't be made, so no processing
  happens) rather than failing open into duplicate processing. This is
  the correct tradeoff for this domain (availability of the Redis
  idempotency layer must be treated as seriously as the payment system's
  own availability).
- Claim TTL sizing is now a critical, non-obvious tuning parameter — see
  ADR-0005. Getting it wrong reintroduces the exact bug this ADR
  prevents (see the illustrative kill-consumer example in chaos/RESULTS.md).

## Limitation: not end-to-end exactly-once

If the process dies after the partner confirms but before the completion
marker is written, the redelivered event calls the partner again. The call
carries `eventId` as an `Idempotency-Key` header; avoiding a duplicate effect
depends on the partner honouring it.

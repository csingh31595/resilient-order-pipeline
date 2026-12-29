# ADR-0007: Acknowledge the offset even on terminal (DLQ) failure

**Status:** Accepted
**Date:** 2026-10-05

## Context

Given ADR-0001 (ack only after the event's fate is durably recorded) and
ADR-0006 (bounded retries, then DLQ), there's a subtle question: once an
event has exhausted retries and been sent to the DLQ, should the original
offset be acknowledged? If not, the consumer will re-read and re-attempt
the same terminally-failed event forever, blocking the partition — the
exact head-of-line-blocking problem ADR-0003 exists to prevent, just
triggered by a different path.

## Decision

Yes: after `DeadLetterPublisher.send()` successfully writes the event to
the DLQ topic (itself a durable, acknowledged write with
`acks=all` + idempotent producer), the original offset is acknowledged.
"Durably recorded" in ADR-0001's sense includes "durably recorded as
failed, in the DLQ" — not only "durably recorded as succeeded."

## Alternatives considered

- **Never ack terminal failures, rely on manual intervention to skip
  (rejected):** blocks the partition indefinitely for every event behind
  the poison pill, which in a shared-partition, high-throughput pipeline
  means an unrelated order's processing is held hostage by one broken
  event. Unacceptable blast radius.
- **Ack immediately on any failure, skip DLQ (rejected):** satisfies
  "don't block the partition" but silently drops the event — violates
  the "no silent data loss" constraint. The DLQ write must complete
  successfully *before* the ack, not instead of tracking the failure.

## Consequences

- If the DLQ write itself fails (e.g., Kafka broker unavailable at that
  moment), the offset is correctly *not* acknowledged, and the event will
  be redelivered and retried from its current attempt count — this is
  the desired fallback, not a bug, and is covered by the idempotency
  claim (ADR-0002) so it doesn't reprocess if the original attempt
  actually succeeded moments before a transient Kafka blip.

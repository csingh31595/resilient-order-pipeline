# ADR-0001: Manual offset commit, acknowledged only after processing completes

**Status:** Accepted
**Date:** 2026-10-02

## Context

Kafka's default `enable.auto.commit=true` commits offsets on a timer,
independent of whether the consumer has actually finished processing the
record. If the application crashes between "offset auto-committed" and
"processing completed," the event is lost forever — the consumer will
never see it again, because the broker believes it was already consumed.

For order/payment events, a silently lost event is worse than almost any
other failure mode: it doesn't show up as an error anywhere, it just
never happens.

## Decision

Use manual acknowledgment (`AckMode.MANUAL`), and only call
`Acknowledgment.acknowledge()` after the event has either:
- completed processing successfully and been marked done in the
  idempotency store, or
- exhausted its retry budget and been durably written to the DLQ topic.

In both cases, the "this event's fate is now durably recorded somewhere
other than just Kafka's commit offset" condition is satisfied before we
ack.

## Alternatives considered

- **Auto-commit (rejected):** simplest, but reintroduces the silent-loss
  window described above. Unacceptable for payment-adjacent events.
- **Kafka transactions end-to-end / exactly-once semantics (EOS)
  (rejected for this layer, used partially):** Kafka's transactional
  producer gives exactly-once *within Kafka* (e.g., consume-transform-
  produce loops), but our side effect of record is an HTTP call to an
  external partner system, which is outside Kafka's transaction boundary.
  EOS alone does not make that external call idempotent, so we still need
  an idempotency store regardless (see ADR-0002). Given that, the added
  operational complexity of full EOS (dedicated transactional
  producers, read-committed consumers, longer commit latency) wasn't
  justified for this service — manual ack + idempotency store achieves
  the same effective guarantee for this code path.

## Consequences

- Redelivery after a crash is expected and normal, not a bug — every
  consumer code path must be safe to run twice. This is why ADR-0002
  exists.
- Slightly higher latency per message (ack happens after the full
  processing path, not on a timer), acceptable at this scale.

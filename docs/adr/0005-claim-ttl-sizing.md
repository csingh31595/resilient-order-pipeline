# ADR-0005: Idempotency claim TTL sizing policy

**Status:** Accepted (revised after chaos test failure)
**Date:** 2026-11-03

## Context

The Redis idempotency claim (ADR-0002) is held for a TTL, after which it
expires and becomes eligible for a new claim — necessary so that a
crashed processor doesn't permanently block all future retries of its
own event. But if the TTL is shorter than how long a legitimate
in-flight attempt can take, a second consumer can win a new claim and
begin processing *while the first attempt is still running*, producing a
duplicate partner confirmation. The illustrative `kill-consumer` example in chaos/RESULTS.md walks through this case.

## Decision

Claim TTL must be set to a value that comfortably exceeds the **p99.9**
(not p50, not p99) end-to-end processing latency for the slowest event
type sharing that idempotency store, including the slowest realistic
partner response time plus retry/backoff time already spent in-process
before a claim would be released. With the current settings (5s read
timeout, 3 attempts, 500ms then 1s backoff) a slow partner takes about 17
seconds at worst, plus connection time. This is derived from configuration;
p99.9 latency has not been measured. Claim TTL is set to 60 seconds,
chosen deliberately over a tighter margin because the cost of a too-short TTL
(duplicate payment confirmation) is far higher than the cost of a
too-long TTL (slightly slower recovery from a genuinely crashed
processor).

## Alternatives considered

- **No TTL, claims released only explicitly (rejected):** if the
  processor crashes before explicit release, the claim is held forever
  and that event can never be retried — reintroduces the silent-loss
  problem ADR-0001 exists to prevent.
- **Short TTL favoring fast recovery (rejected, this was the original
  config that failed in chaos testing):** optimizes for a rare case
  (crashed processor) at the cost of the common case (slow but healthy
  processing), inverted from the right priority for this domain.
- **Per-event-type TTL instead of one global value (deferred, noted in
  DESIGN.md "what I'd do differently at scale"):** more correct long
  term, since different event types have different latency profiles, but
  not implemented in this project to keep the dedup mechanism easy to
  reason about; worth doing before this pattern is copied to a second
  service with meaningfully different latency characteristics.

## Consequences

- This value must be re-validated whenever the partner-confirm call path
  changes (e.g., an added retry, a slower new partner integration) — it
  is not "set once and forget." Added to the architecture review
  checklist for any change touching `PartnerServiceClient`.
- `IdempotencyRaceTest` and the `kill-consumer` chaos scenario together
  form the regression test for this specific failure mode — both must be
  run (or at minimum the chaos scenario re-run) before changing
  `claim-ttl-seconds`.

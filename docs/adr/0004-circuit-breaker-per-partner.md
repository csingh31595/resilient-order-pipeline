# ADR-0004: Circuit breaker on the partner client, scoped per-partner (not global)

**Status:** Accepted
**Date:** 2026-10-08
**Related:** docs/postmortems/PM-0002

## Context

This pipeline calls out to ~15 independent partner systems. Partner
availability is, empirically, not correlated — one GDS partner degrading
has no bearing on the others' health. A circuit breaker protects this
service's own thread pool and the partner from being hammered with
requests it can't serve, but if implemented as a single global breaker
shared across all partner calls, one degraded partner would trip the
breaker for *all* partners, including healthy ones — turning a
single-partner incident into a platform-wide outage. That is a strictly
worse outcome than doing nothing.

## Decision

Resilience4j circuit breaker instances are keyed by `partnerId`, created on
first use from the shared `partnerService` config. Each partner's breaker
opens and recovers independently based on that partner's own call history.

## Alternatives considered

- **Single global breaker (rejected):** described above — turns isolated
  incidents into platform-wide ones.
- **No circuit breaker, bare retry only (rejected):** retrying against an
  already-degraded partner amplifies load on a system that's already
  struggling, often turning a partial outage into a total one for that
  partner (and risking that partner's own cascading failure, which then
  takes longer for them to recover from, extending our own incident).
- **Bulkhead (separate thread pools) instead of circuit breaker
  (considered as a complement, not a substitute):** bulkheads limit
  concurrent calls per partner, which is valuable for resource isolation,
  but don't by themselves stop issuing calls to a partner that is 100%
  failing — they'd still consume (bounded) resources on guaranteed
  failures. A production variant would use both; this repo implements only the
  breaker.

## Consequences

- Configuration surface grows linearly with partner count — need
  sensible defaults, and (not yet implemented here) the ability to override
  per-partner thresholds
  (a payment partner's failure budget should likely be tighter than a
  non-critical metadata partner's).
- Requires the `/actuator/circuitbreakers` endpoint (or equivalent) to be
  part of the standard on-call dashboard, so a partner-specific incident
  is immediately visible as "breaker open for partner X," not just
  generic elevated error rates.

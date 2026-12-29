# PM-0002: A degraded GDS partner nearly cascaded into a platform-wide incident

> **Illustrative scenario.** The events, figures, action-item statuses and
> outcomes below are not records from running this code.

**Status:** Resolved (via architectural change, not just incident response)
**Severity:** SEV-2 (one partner integration fully degraded; platform-wide
impact narrowly avoided)
**Date range:** illustrative, modeled on the circuit-breaker rollout
described in ADR-0004

> Like PM-0001, this is a generalized write-up showing the postmortem format
> and the reasoning behind ADR-0004, set on a shared multi-partner booking
> platform.

## Summary

One of the ~15 GDS partner integrations began returning elevated error
rates and significantly increased latency during a partner-side incident.
Before circuit breakers were in place, this service kept retrying every
failed call at full rate, which:
1. Kept load on the already-degraded partner elevated, likely extending
   their recovery time, and
2. Exhausted this service's own available HTTP client threads/connections
   waiting on slow calls to the degraded partner, which began causing
   **unrelated, healthy partner calls** sharing the same thread pool to
   queue up and time out too.

This is the exact failure mode the circuit breaker design in ADR-0004 and
the `degrade-partner.sh` chaos script now specifically test for.

## Impact

- Full confirmation failures for orders routed to the degraded partner
  for the duration of their incident (expected, not avoidable without the
  partner itself recovering).
- Elevated latency and a growing number of timeouts for *other, healthy*
  partners' confirmations — the avoidable part of this incident, caused
  by thread pool exhaustion rather than any problem with those partners.
- Consumer lag grew across the board (not just for the degraded
  partner's events) as processing slowed platform-wide.

## Root cause

No circuit breaker (or equivalent call-suppression mechanism) existed on
the partner client. Retry-with-backoff existed, but retry alone does not
stop issuing new calls to a partner that is reliably failing — it just
delays them slightly, which under sustained load is not meaningfully
different from retrying immediately from a resource-exhaustion
standpoint. Additionally, all partner calls shared a single HTTP client
thread pool, with no per-partner isolation, so one partner's slow calls
could consume capacity needed for healthy partners' fast calls.

## What went well

- The event-driven, Kafka-based architecture meant no orders were lost
  during the incident — once the partner recovered, the retry topic
  (ADR-0003) and bounded-retry/DLQ design (ADR-0006) ensured affected
  orders were eventually confirmed or correctly routed to DLQ for
  investigation, rather than silently dropped.
- Monitoring (New Relic/Splunk) surfaced the latency spike quickly,
  giving a clear signal within minutes rather than this being discovered
  via a customer complaint.

## What went poorly

- The platform-wide spillover to healthy partners was avoidable and
  wasn't anticipated in the original design — there was no architectural
  reason one partner's incident should ever be able to degrade another's
  call path.
- No existing mechanism (dashboard or alert) distinguished "partner X is
  down" from "our own thread pool is exhausted because of partner X" —
  these present similarly from the outside (elevated latency, timeouts)
  but require different responses.

## Action items

| Action | Owner | Status |
|---|---|---|
| Add per-partner circuit breaker (Resilience4j), scoped so one partner's breaker state can't affect another's calls | Tech lead | Done — ADR-0004 |
| Add per-partner bulkhead (separate thread pool / connection pool budget) | Platform team | Not implemented in this repo |
| Add `/actuator/circuitbreakers` (or equivalent) to the standard on-call dashboard, broken out per partner | Tech lead | Done |
| Build a repeatable chaos test (`degrade-partner.sh`) to verify breaker behavior before relying on it in production, and re-run it after any change to breaker config | Tech lead | Script written; no recorded run yet |

## Outcome

With the circuit breaker in place, a repeat of this incident pattern should
be contained to the degraded partner. `degrade-partner.sh` is there to verify
that; the 2026-11-04 entry in `chaos/RESULTS.md` is an illustrative example,
not a measured result.
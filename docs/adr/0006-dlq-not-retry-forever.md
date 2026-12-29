# ADR-0006: Bounded retries with DLQ, not infinite retry

**Status:** Accepted
**Date:** 2026-10-05

## Context

Some failures are transient (brief partner blip, network hiccup) and
worth retrying. Others are permanent for a given event (malformed data,
a partner rejecting the request as invalid, a logic bug triggered by a
specific payload shape) — retrying these forever wastes resources,
inflates consumer lag indefinitely, and delays the point at which a human
notices something is actually broken.

## Decision

Each event tracks `attempt` count. After `app.pipeline.max-attempts`
(default 5) failed attempts, the event is routed to
`order-events.DLQ` with the failure reason and attempt count attached as
headers, and processing moves on. DLQ'd events are visible to
dashboards/alerts and are expected to be triaged by a human, or replayed
with `POST /actuator/dlqreplay` once the root cause is fixed. The replay is
manual and in bulk, with no way to edit or pick individual events.

## Alternatives considered

- **Infinite retry (rejected):** masks the distinction between "will
  succeed on the next try" and "will never succeed as currently
  formed," and silently grows unbounded lag during a sustained partner
  outage.
- **Drop after max attempts, no DLQ (rejected):** satisfies the
  "don't retry forever" goal but violates the "no silent data loss"
  constraint from DESIGN.md's priority list — a dropped order is exactly
  the failure mode we're most trying to avoid.
- **Max-attempts as a single global constant for all event types
  (accepted as the simplification in this project, flagged as a
  production gap):** different event types arguably warrant different
  retry budgets (e.g., a payment capture might deserve more attempts
  before giving up than a non-critical metadata sync); noted in
  DESIGN.md rather than over-engineered here.

## Consequences

- DLQ depth becomes a required alerting signal — a DLQ that's silently
  growing is just a slower version of the "silent data loss" problem this
  ADR is meant to solve, if nobody's watching it.
- Needs a documented, tested replay path, or the DLQ becomes a graveyard
  instead of a recovery mechanism.

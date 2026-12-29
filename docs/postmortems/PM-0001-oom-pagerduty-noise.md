# PM-0001: Recurring OOM-triggered PagerDuty pages from undersized consumer pods

> **Illustrative scenario.** The events, figures, action-item statuses and
> outcomes below are not records from running this code.

**Status:** Resolved
**Severity:** SEV-3 (recurring on-call burden, no customer-facing impact)
**Date range:** modeled on a recurring pattern over several months prior to tuning

> This postmortem describes a common pattern: undersized memory limits and
> autoscaling settings causing repeated OOM kills. It is written to show the
> format and reasoning.

## Summary

Several of the ~15 partner-facing microservices sharing this pipeline's
deployment pattern were experiencing recurring OOM kills under peak
traffic, each one triggering a PagerDuty page. The pages were individually
low-severity (pods restarted automatically, Kafka redelivery meant no
data was lost — see ADR-0001/0002), but the *frequency* was the real
problem: on-call engineers were being woken up multiple times a week for
an issue whose root cause was never actually being fixed, only
auto-remediated.

## Impact

- No confirmed data loss or duplicate processing (the idempotency design
  in ADR-0002 held up under this failure mode — this incident is part of
  why that design exists).
- Sustained on-call fatigue: repeated low-severity pages reduce trust in
  the alerting system and make it harder to notice a genuinely novel
  SEV-1 when it occurs, because the on-call engineer is conditioned to
  expect "it's probably the OOM thing again."
- Indirect cost efficiency problem: pods were being over-provisioned
  reactively (bumping memory limits ad hoc after each incident) rather
  than right-sized, inflating infrastructure cost without actually fixing
  the underlying issue.

## Root cause

Memory limits and Horizontal Pod Autoscaler thresholds had been set once,
early on, based on initial load testing, and never revisited as traffic
patterns and payload sizes evolved. Specifically:
- HPA was scaling on CPU utilization only, not memory, so a
  memory-pressure situation wasn't triggering horizontal scale-out before
  individual pods hit their memory limit.
- Peak-hour traffic bursts (correlated with partner booking patterns, not
  uniform throughout the day) meant average utilization metrics looked
  healthy while peak-minute utilization was regularly brushing the limit.

## What went well

- The event-driven architecture meant pod restarts were safe by design —
  this is a case where getting ADR-0001/0002 right in advance turned a
  potential data-loss incident into "merely" an on-call-fatigue problem.
- Circuit breakers (ADR-0004) prevented the OOM-ing services from taking
  down partner integrations that happened to share infrastructure.

## What went poorly

- No one owned systematically revisiting resource/HPA configuration as a
  recurring practice — it was treated as a one-time setup task rather
  than something that needed to track evolving traffic.
- Each incident was individually triaged and closed without a
  cross-incident pattern review, so the recurring nature of the problem
  wasn't visible until someone specifically looked at PagerDuty frequency
  trends over a multi-month window.

## Action items

| Action | Owner | Status |
|---|---|---|
| Switch HPA to scale on both CPU and memory utilization, with memory threshold set below the OOM limit with headroom | Tech lead | Done |
| Establish a monthly/bi-monthly HPA and resource-limit tuning review as a standing practice, not ad hoc | Tech lead | Done |
| Add peak-minute (not just average) memory utilization to the on-call dashboard | Platform team | Done |
| Track OOM-triggered page frequency as an explicit metric reviewed in team retro | Tech lead / team | Done |

## Outcome

Following the move to a regular HPA/resource tuning cadence, OOM-related
pages dropped to near-zero within the third month of sustained tuning,
removing a recurring on-call burden and improving infrastructure cost
efficiency by right-sizing rather than over-provisioning reactively.

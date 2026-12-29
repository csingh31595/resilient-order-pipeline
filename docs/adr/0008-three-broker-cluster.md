# ADR-0008: Three-broker Kafka cluster (RF=3, min-isr=2) in every environment, including local dev

**Status:** Accepted
**Date:** 2026-10-10

## Context

It's common for local/dev `docker-compose.yml` setups to run a
single-broker Kafka instance for simplicity. That's fine for basic
functional testing, but it makes it impossible to exercise — or even
accidentally discover — broker-failure behavior locally, which means the
first time anyone sees what happens when a broker goes down is in a real
incident in a shared environment.

## Decision

`docker-compose.yml` runs 3 Kafka brokers with
`replication-factor=3` / `min.insync.replicas=2` in every environment
this repo defines, matching the HA posture a real production deployment
of this pattern would use. `chaos/kill-broker.sh` specifically depends on
there being a broker that can be killed while the cluster keeps serving
traffic.

## Alternatives considered

- **Single-broker local dev, 3-broker production only (rejected):**
  cheaper to run locally, but means the chaos-tested failure mode and the
  locally-developed-against environment are different systems — anyone
  reasoning about broker failure locally would be reasoning about a
  topology that doesn't exist where it matters.
- **KRaft mode without the full 3-broker topology (considered, not used
  here):** reduces operational complexity (no ZooKeeper) and is the
  direction Kafka is moving; this project uses ZooKeeper-mode images for
  broader compatibility with the Testcontainers/Spring Kafka test tooling
  version pinned in pom.xml, but a KRaft-based 3-broker setup would be a
  reasonable, arguably preferable, alternative today.

## Consequences

- Higher local resource usage (3 broker containers instead of 1) —
  acceptable tradeoff given this repo's explicit purpose is to let chaos
  scripts exercise real HA behavior, not just to run the fastest possible
  local dev loop.

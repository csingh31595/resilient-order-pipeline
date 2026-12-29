package com.example.orderpipeline.idempotency;

import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;

/**
 * Redis implementation. Uses SETNX-style atomic claim (via `setIfAbsent`)
 * so that two consumer threads/instances racing on the same eventId can
 * never both proceed — only one wins the claim.
 *
 * Claim TTL exists so that a crashed processor doesn't permanently block
 * retries of its own event (see docs/postmortems/PM-0001 for what
 * happens when this TTL is set wrong).
 */
public class RedisIdempotencyStore implements IdempotencyStore {

    private static final String CLAIM_PREFIX = "order-pipeline:claim:";
    private static final String DONE_PREFIX = "order-pipeline:done:";

    // How long a processing claim is held before it's considered abandoned
    // and eligible for retry. Must be comfortably longer than the slowest
    // realistic processing time (p99.9), or you re-introduce duplicate
    // processing under load — see ADR-0002, "Claim TTL sizing".
    private final Duration claimTtl;

    // Completed markers are retained far longer than the claim TTL so that
    // a very late redelivery (e.g. a stuck consumer rejoining after a long
    // GC pause or a partition reassignment delay) is still recognized as
    // already-done rather than reprocessed.
    private final Duration completedTtl;

    private final StringRedisTemplate redis;

    public RedisIdempotencyStore(
            StringRedisTemplate redis,
            Duration claimTtl,
            Duration completedTtl
    ) {
        this.redis = redis;
        this.claimTtl = claimTtl;
        this.completedTtl = completedTtl;
    }

    @Override
    public boolean tryClaim(String eventId) {
        if (isCompleted(eventId)) {
            return false;
        }
        Boolean claimed = redis.opsForValue()
                .setIfAbsent(CLAIM_PREFIX + eventId, "in-flight", claimTtl);
        return Boolean.TRUE.equals(claimed);
    }

    @Override
    public void markCompleted(String eventId) {
        redis.opsForValue().set(DONE_PREFIX + eventId, "done", completedTtl);
        redis.delete(CLAIM_PREFIX + eventId);
    }

    @Override
    public void release(String eventId) {
        redis.delete(CLAIM_PREFIX + eventId);
    }

    @Override
    public boolean isCompleted(String eventId) {
        return Boolean.TRUE.equals(redis.hasKey(DONE_PREFIX + eventId));
    }
}

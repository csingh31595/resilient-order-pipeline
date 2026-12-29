package com.example.orderpipeline.idempotency;

/**
 * Tracks which event IDs have already been processed to completion, so that
 * redelivery (consumer rebalance, retry after a slow commit, producer
 * retry) does not cause the same order mutation to apply twice.
 *
 * This is the mechanism that gets you "exactly-once processing semantics"
 * in practice on top of Kafka's at-least-once delivery guarantee — see
 * ADR-0002 for why we did this instead of relying on Kafka transactions
 * end-to-end.
 */
public interface IdempotencyStore {

    /**
     * Atomically marks eventId as "in flight" if and only if it has not
     * been seen before (or its previous claim has expired). Returns true
     * if this call won the claim and processing should proceed; false if
     * another attempt already claimed or completed it.
     */
    boolean tryClaim(String eventId);

    /** Marks eventId as durably completed, so future claims are rejected. */
    void markCompleted(String eventId);

    /** Releases a claim without marking completion, e.g. after a failure, so retries can proceed. */
    void release(String eventId);

    boolean isCompleted(String eventId);
}

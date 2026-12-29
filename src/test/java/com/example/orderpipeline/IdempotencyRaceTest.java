package com.example.orderpipeline;

import com.example.orderpipeline.idempotency.IdempotencyStore;
import org.junit.jupiter.api.Test;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies the core correctness property the whole pipeline depends on:
 * under concurrent redelivery of the SAME eventId (e.g. two consumer
 * instances both picked it up right after a rebalance), exactly one
 * caller wins the claim and proceeds to process it.
 *
 * This uses a simple in-memory fake rather than real Redis, because the
 * property under test is about claim semantics, not about Redis itself —
 * the Testcontainers test covers the real integration path.
 */
class IdempotencyRaceTest {

    @Test
    void onlyOneOfManyConcurrentClaimsSucceeds() throws InterruptedException {
        IdempotencyStore store = new InMemoryIdempotencyStore();
        String eventId = "evt-race-1";
        int threads = 50;

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch go = new CountDownLatch(1);
        AtomicInteger winners = new AtomicInteger();

        for (int i = 0; i < threads; i++) {
            pool.submit(() -> {
                ready.countDown();
                try {
                    go.await();
                } catch (InterruptedException ignored) {
                }
                if (store.tryClaim(eventId)) {
                    winners.incrementAndGet();
                }
            });
        }

        ready.await();
        go.countDown();
        pool.shutdown();
        pool.awaitTermination(5, TimeUnit.SECONDS);

        assertThat(winners.get())
                .as("exactly one concurrent attempt should win the idempotency claim")
                .isEqualTo(1);
    }

    @Test
    void completedEventsAreNeverReClaimed() {
        IdempotencyStore store = new InMemoryIdempotencyStore();
        String eventId = "evt-done-1";

        assertThat(store.tryClaim(eventId)).isTrue();
        store.markCompleted(eventId);

        assertThat(store.isCompleted(eventId)).isTrue();
        assertThat(store.tryClaim(eventId))
                .as("a completed event must never be re-claimed, even after redelivery")
                .isFalse();
    }

    /** Minimal thread-safe fake standing in for Redis in unit tests. */
    static class InMemoryIdempotencyStore implements IdempotencyStore {
        private final ConcurrentHashMap<String, Boolean> claims = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, Boolean> completed = new ConcurrentHashMap<>();

        @Override
        public boolean tryClaim(String eventId) {
            if (completed.containsKey(eventId)) return false;
            return claims.putIfAbsent(eventId, true) == null;
        }

        @Override
        public void markCompleted(String eventId) {
            completed.put(eventId, true);
            claims.remove(eventId);
        }

        @Override
        public void release(String eventId) {
            claims.remove(eventId);
        }

        @Override
        public boolean isCompleted(String eventId) {
            return completed.containsKey(eventId);
        }
    }
}

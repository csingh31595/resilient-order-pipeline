package com.example.orderpipeline.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;

/**
 * An order/booking event flowing through the pipeline.
 *
 * `eventId` is the idempotency key: producers generate it once per logical
 * event (e.g. UUID derived from source system + source record id), and it
 * stays the same across retries/redeliveries. Consumers dedupe on this
 * field — never on Kafka offset, which is not safe across rebalances or
 * producer retries. See ADR-0002.
 */
public final class OrderEvent {

    private final String eventId;
    private final String orderId;
    private final String partnerId;
    private final OrderEventType type;
    private final BigDecimal amount;
    private final String currency;
    private final Instant occurredAt;
    private final int attempt;

    @JsonCreator
    public OrderEvent(
            @JsonProperty("eventId") String eventId,
            @JsonProperty("orderId") String orderId,
            @JsonProperty("partnerId") String partnerId,
            @JsonProperty("type") OrderEventType type,
            @JsonProperty("amount") BigDecimal amount,
            @JsonProperty("currency") String currency,
            @JsonProperty("occurredAt") Instant occurredAt,
            @JsonProperty("attempt") int attempt
    ) {
        this.eventId = Objects.requireNonNull(eventId, "eventId");
        this.orderId = Objects.requireNonNull(orderId, "orderId");
        this.partnerId = Objects.requireNonNull(partnerId, "partnerId");
        this.type = Objects.requireNonNull(type, "type");
        this.amount = amount;
        this.currency = currency;
        this.occurredAt = Objects.requireNonNull(occurredAt, "occurredAt");
        this.attempt = Math.max(0, attempt); // comes from outside; never negative
    }

    /** A copy with a fresh retry budget, for replaying from the DLQ. */
    public OrderEvent withAttemptsReset() {
        return new OrderEvent(eventId, orderId, partnerId, type, amount, currency, occurredAt, 0);
    }

    public OrderEvent withIncrementedAttempt() {
        return new OrderEvent(eventId, orderId, partnerId, type, amount, currency, occurredAt, attempt + 1);
    }

    @JsonProperty("eventId")
    public String eventId() { return eventId; }
    @JsonProperty("orderId")
    public String orderId() { return orderId; }
    @JsonProperty("partnerId")
    public String partnerId() { return partnerId; }
    @JsonProperty("type")
    public OrderEventType type() { return type; }
    @JsonProperty("amount")
    public BigDecimal amount() { return amount; }
    @JsonProperty("currency")
    public String currency() { return currency; }
    @JsonProperty("occurredAt")
    public Instant occurredAt() { return occurredAt; }
    @JsonProperty("attempt")
    public int attempt() { return attempt; }

    @Override
    public String toString() {
        return "OrderEvent{eventId=%s, orderId=%s, partnerId=%s, type=%s, attempt=%d}"
                .formatted(eventId, orderId, partnerId, type, attempt);
    }
}

package com.example.orderpipeline.consumer;

import com.example.orderpipeline.dlq.DeadLetterPublisher;
import com.example.orderpipeline.idempotency.IdempotencyStore;
import com.example.orderpipeline.model.OrderEvent;
import com.example.orderpipeline.service.OrderProcessingService;
import com.example.orderpipeline.service.PartnerServiceClient.UnknownPartnerException;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * Consumes order/booking events and drives them through processing.
 *
 * Manual ack mode (see KafkaConfig) is deliberate:
 * we only commit the offset after the idempotency store has durably
 * recorded completion, so a crash between "processed" and "committed"
 * results in redelivery (safe, because of the idempotency claim) rather
 * than silent data loss (unsafe). See ADR-0001 and ADR-0002.
 *
 * Max in-flight retry attempts before DLQ is configured via
 * app.pipeline.max-attempts (default 5) rather than hardcoded, because
 * the right number differs by event type — payment events get fewer
 * retries than, e.g., non-financial metadata updates.
 */
@Component
public class OrderEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventConsumer.class);

    private final IdempotencyStore idempotencyStore;
    private final OrderProcessingService processingService;
    private final DeadLetterPublisher deadLetterPublisher;
    private final int maxAttempts;
    private final MeterRegistry meterRegistry;

    public OrderEventConsumer(
            IdempotencyStore idempotencyStore,
            OrderProcessingService processingService,
            DeadLetterPublisher deadLetterPublisher,
            @Value("${app.pipeline.max-attempts:5}") int maxAttempts,
            MeterRegistry meterRegistry
    ) {
        this.meterRegistry = meterRegistry;
        this.idempotencyStore = idempotencyStore;
        this.processingService = processingService;
        this.deadLetterPublisher = deadLetterPublisher;
        this.maxAttempts = maxAttempts;
    }

    @KafkaListener(
            topics = "order-events",
            groupId = "order-pipeline-consumer",
            containerFactory = "orderEventListenerContainerFactory"
    )
    public void onOrderEvent(OrderEvent event, Acknowledgment ack) {
        // Ack only once the outcome is durable (completed, or published to the
        // retry topic or DLQ). If handle() throws, the offset is not committed
        // and the container's error handler redelivers.
        handle(event);
        ack.acknowledge();
    }

    @KafkaListener(
            topics = "order-events.retry",
            groupId = "order-pipeline-retry",
            containerFactory = "orderEventListenerContainerFactory"
    )
    public void onRetryEvent(
            OrderEvent event,
            @Header(KafkaHeaders.RECEIVED_TIMESTAMP) long publishedAt,
            Acknowledgment ack
    ) {
        // Exponential backoff: 1s, 2s, 4s ... by attempt. nack() pauses this
        // retry consumer while it keeps polling; the main topic is unaffected.
        long waitMillis = publishedAt + Duration.ofSeconds(1L << Math.min(event.attempt(), 6)).toMillis()
                - System.currentTimeMillis();
        if (waitMillis > 0) {
            ack.nack(Duration.ofMillis(waitMillis));
            return;
        }
        handle(event);
        ack.acknowledge();
    }

    private void handle(OrderEvent event) {
        if (idempotencyStore.isCompleted(event.eventId())) {
            log.info("Skipping already-completed event {}", event.eventId());
            meterRegistry.counter("orderpipeline.idempotency.rejected").increment();
            return;
        }

        if (!idempotencyStore.tryClaim(event.eventId())) {
            // The claim holder may have crashed, so don't drop the event:
            // check again later without using up an attempt.
            processingService.scheduleRetry(event, new IllegalStateException("claimed by another attempt"));
            return;
        }

        try {
            processingService.process(event);
        } catch (Exception ex) {
            idempotencyStore.release(event.eventId());

            // Retrying can't make an unknown partner known.
            if (ex instanceof UnknownPartnerException || event.attempt() >= maxAttempts) {
                deadLetterPublisher.send(event, ex);
                meterRegistry.counter("orderpipeline.events.dead_lettered").increment();
            } else {
                // Redeliver via the retry topic rather than blocking this
                // partition for every other order behind it.
                processingService.scheduleRetry(event.withIncrementedAttempt(), ex);
                meterRegistry.counter("orderpipeline.events.retried").increment();
            }
            return;
        }
        idempotencyStore.markCompleted(event.eventId());
        meterRegistry.counter("orderpipeline.events.processed").increment();
    }
}

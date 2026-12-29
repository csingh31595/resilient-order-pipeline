package com.example.orderpipeline.service;

import com.example.orderpipeline.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;

/**
 * Core business logic for applying an order event, plus retry scheduling.
 *
 * Retries are republished to a retry topic, whose consumer applies
 * exponential backoff (see ADR-0003) rather than retried in-process, so that a
 * transient partner-service blip doesn't hold up the consumer thread or
 * the partition for unrelated orders.
 */
@Service
public class OrderProcessingService {

    private static final Logger log = LoggerFactory.getLogger(OrderProcessingService.class);
    private static final String RETRY_TOPIC = "order-events.retry";

    private final PartnerServiceClient partnerServiceClient;
    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    public OrderProcessingService(
            PartnerServiceClient partnerServiceClient,
            KafkaTemplate<String, OrderEvent> kafkaTemplate
    ) {
        this.partnerServiceClient = partnerServiceClient;
        this.kafkaTemplate = kafkaTemplate;
    }

    public void process(OrderEvent event) {
        switch (event.type()) {
            case BOOKING_CREATED, PAYMENT_AUTHORIZED, PAYMENT_CAPTURED, PROTECTION_ATTACHED -> {
                var confirmation = partnerServiceClient.confirm(event);
                log.info("Order {} confirmed with partner {} -> {}",
                        event.orderId(), event.partnerId(), confirmation.status());
            }
            case BOOKING_CANCELLED -> log.info("Order {} cancelled, no partner confirmation needed", event.orderId());
        }
    }

    public void scheduleRetry(OrderEvent event, Throwable cause) {
        log.info("Scheduling retry for event {} (attempt {}) due to: {}",
                event.eventId(), event.attempt(), cause.getMessage());

        // Wait for the broker's ack: the caller commits the original offset next.
        kafkaTemplate.send(RETRY_TOPIC, event.orderId(), event).join();
    }
}

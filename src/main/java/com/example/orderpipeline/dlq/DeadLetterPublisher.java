package com.example.orderpipeline.dlq;

import com.example.orderpipeline.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;

/**
 * Routes events that exhausted their retry budget to a dead-letter topic
 * instead of blocking the partition or silently dropping data.
 *
 * Every DLQ message carries why it failed and how many times it was tried,
 * so the on-call engineer (or the retry-review tool) doesn't have to
 * reconstruct that from logs under pressure — see docs/postmortems/PM-0001,
 * where exactly this gap cost 40 minutes of triage time.
 */
@Component
public class DeadLetterPublisher {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterPublisher.class);
    private static final String DLQ_TOPIC = "order-events.DLQ";

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    public DeadLetterPublisher(KafkaTemplate<String, OrderEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void send(OrderEvent event, Throwable cause) {
        log.warn("Routing event {} to DLQ after {} attempts: {}",
                event.eventId(), event.attempt(), cause.toString());

        var message = MessageBuilder
                .withPayload(event)
                .setHeader(KafkaHeaders.TOPIC, DLQ_TOPIC)
                .setHeader(KafkaHeaders.KEY, event.orderId())
                .setHeader("x-failure-reason", cause.getClass().getSimpleName() + ": " + cause.getMessage())
                .setHeader("x-failed-attempt", event.attempt())
                .build();

        kafkaTemplate.send(message).join();
    }
}

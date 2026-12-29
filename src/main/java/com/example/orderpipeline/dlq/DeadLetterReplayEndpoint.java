package com.example.orderpipeline.dlq;

import com.example.orderpipeline.model.OrderEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.WriteOperation;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.lang.Nullable;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * POST /actuator/dlqreplay sends dead-lettered events back to order-events
 * with a fresh retry budget. Run it once the cause (say, a partner outage) is
 * fixed. Already-completed events are skipped by the idempotency store.
 *
 * Each call handles what was on the DLQ when it started and remembers where it
 * got to, so an event is replayed once per time it is dead-lettered. Records
 * that aren't readable OrderEvents are counted and left on the topic.
 */
@Component
@Endpoint(id = "dlqreplay")
public class DeadLetterReplayEndpoint {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterReplayEndpoint.class);
    private static final String GROUP = "order-pipeline-dlq-replay";

    private final KafkaProperties kafkaProperties;
    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public DeadLetterReplayEndpoint(KafkaProperties kafkaProperties,
                                    KafkaTemplate<String, OrderEvent> kafkaTemplate,
                                    ObjectMapper objectMapper) {
        this.kafkaProperties = kafkaProperties;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    @WriteOperation
    public synchronized Result replay(@Nullable Integer max) {
        int limit = max == null ? 1000 : max;
        Map<String, Object> config = new HashMap<>(kafkaProperties.buildConsumerProperties(null));
        config.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        int replayed = 0;
        int unreadable = 0;
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new ByteArrayDeserializer())) {
            var partitions = consumer.partitionsFor("order-events.DLQ").stream()
                    .map(info -> new TopicPartition(info.topic(), info.partition()))
                    .toList();
            consumer.assign(partitions);
            var ends = consumer.endOffsets(partitions);
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();

            while (replayed + unreadable < limit && System.nanoTime() < deadline
                    && partitions.stream().anyMatch(p -> consumer.position(p) < ends.get(p))) {
                for (var record : consumer.poll(Duration.ofMillis(500))) {
                    var partition = new TopicPartition(record.topic(), record.partition());
                    if (record.offset() >= ends.get(partition) || replayed + unreadable >= limit) {
                        continue;
                    }
                    OrderEvent event = parse(record.value());
                    if (event == null) {
                        unreadable++;
                    } else {
                        kafkaTemplate.send("order-events", event.orderId(), event.withAttemptsReset()).join();
                        replayed++;
                    }
                    consumer.commitSync(Map.of(partition, new OffsetAndMetadata(record.offset() + 1)));
                }
            }
        }
        log.info("DLQ replay: {} replayed, {} unreadable", replayed, unreadable);
        return new Result(replayed, unreadable);
    }

    private OrderEvent parse(byte[] value) {
        try {
            return value == null ? null : objectMapper.readValue(value, OrderEvent.class);
        } catch (IOException | RuntimeException ex) {
            return null;
        }
    }

    public record Result(int replayed, int unreadable) {}
}

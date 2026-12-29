package com.example.orderpipeline.config;

import com.example.orderpipeline.idempotency.IdempotencyStore;
import com.example.orderpipeline.idempotency.RedisIdempotencyStore;
import com.example.orderpipeline.model.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RetriableException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataAccessException;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;

import org.springframework.util.backoff.FixedBackOff;

import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

@Configuration
public class KafkaConfig {

    // Declared so all topics exist at startup: creating one with 3 replicas
    // fails while a broker is down.
    @Bean
    public KafkaAdmin.NewTopics pipelineTopics() {
        return new KafkaAdmin.NewTopics(
                TopicBuilder.name("order-events").partitions(3).replicas(3).build(),
                TopicBuilder.name("order-events.retry").partitions(3).replicas(3).build(),
                TopicBuilder.name("order-events.DLQ").partitions(3).replicas(3).build());
    }

    @Bean
    public ProducerFactory<String, OrderEvent> producerFactory(KafkaProperties props) {
        Map<String, Object> config = new HashMap<>(props.buildProducerProperties(null));
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        // Producer idempotence prevents duplicate writes caused by the
        // producer's own retries on transient broker errors (distinct from,
        // and complementary to, the application-level idempotency store
        // which handles redelivery to *consumers*). See ADR-0002.
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean
    public KafkaTemplate<String, OrderEvent> kafkaTemplate(ProducerFactory<String, OrderEvent> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    public ConsumerFactory<String, OrderEvent> consumerFactory(KafkaProperties props) {
        Map<String, Object> config = new HashMap<>(props.buildConsumerProperties(null));
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.StringDeserializer.class);
        // ErrorHandlingDeserializer turns a malformed record into a handled
        // error instead of an endless poll failure.
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        config.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class);
        // Always OrderEvent, so producers need not send type headers.
        config.put(JsonDeserializer.VALUE_DEFAULT_TYPE, OrderEvent.class.getName());
        config.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);
        config.put(JsonDeserializer.TRUSTED_PACKAGES, "com.example.orderpipeline.model");
        // Manual commit: we commit only after the idempotency store marks
        // the event completed, so a mid-processing crash means redelivery,
        // not silent loss. Paired with Acknowledgment.acknowledge() in the
        // listener. See ADR-0001.
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        // Bounded poll batch and max interval so a slow partner call can't
        // be mistaken by the broker for a dead consumer and trigger an
        // unnecessary rebalance storm (see docs/postmortems/PM-0002).
        config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 50);
        config.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300_000);
        return new DefaultKafkaConsumerFactory<>(config);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderEvent> orderEventListenerContainerFactory(
            ConsumerFactory<String, OrderEvent> consumerFactory,
            KafkaTemplate<String, OrderEvent> kafkaTemplate,
            KafkaProperties props
    ) {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, OrderEvent>();
        factory.setConsumerFactory(consumerFactory);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        // Concurrency matches partition count in production (configured per
        // environment); kept here as a knob, not hardcoded to 1.
        factory.setConcurrency(3);

        // Unreadable records go to the DLQ as raw bytes; other unexpected
        // errors are retried three times first.
        Map<String, Object> bytesConfig = new HashMap<>(props.buildProducerProperties(null));
        bytesConfig.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.StringSerializer.class);
        bytesConfig.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.ByteArraySerializer.class);
        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, new KafkaTemplate<>(new DefaultKafkaProducerFactory<String, byte[]>(bytesConfig)));
        templates.put(Object.class, kafkaTemplate);
        var recoverer = new DeadLetterPublishingRecoverer(templates,
                (record, ex) -> new TopicPartition("order-events.DLQ", -1));
        var errorHandler = new DefaultErrorHandler(recoverer, new FixedBackOff(1000, 3));
        // A Redis or Kafka outage says nothing about the event, so keep
        // retrying until it clears instead of dead-lettering healthy events.
        errorHandler.setBackOffFunction((record, ex) -> isInfrastructureFailure(ex)
                ? new FixedBackOff(1000, FixedBackOff.UNLIMITED_ATTEMPTS)
                : null);
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }

    private static boolean isInfrastructureFailure(Throwable ex) {
        for (Throwable t = ex; t != null; t = t.getCause()) {
            if (t instanceof DataAccessException || t instanceof RetriableException) {
                return true;
            }
        }
        return false;
    }

    @Bean
    public IdempotencyStore idempotencyStore(
            StringRedisTemplate redisTemplate,
            @Value("${app.pipeline.idempotency.claim-ttl-seconds:60}") long claimTtlSeconds,
            @Value("${app.pipeline.idempotency.completed-ttl-hours:72}") long completedTtlHours
    ) {
        return new RedisIdempotencyStore(
                redisTemplate,
                Duration.ofSeconds(claimTtlSeconds),
                Duration.ofHours(completedTtlHours)
        );
    }
}

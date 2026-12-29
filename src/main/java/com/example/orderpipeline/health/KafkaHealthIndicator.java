package com.example.orderpipeline.health;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * DOWN when the brokers can't be reached, or a pipeline topic has too few
 * in-sync replicas to accept writes.
 */
@Component("kafka")
public class KafkaHealthIndicator implements HealthIndicator, DisposableBean {

    private static final List<String> TOPICS = List.of("order-events", "order-events.retry", "order-events.DLQ");
    private static final int MIN_IN_SYNC = 2; // matches min.insync.replicas

    private final Admin admin;

    public KafkaHealthIndicator(KafkaAdmin kafkaAdmin) {
        Map<String, Object> config = new HashMap<>(kafkaAdmin.getConfigurationProperties());
        config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000);
        config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 3000);
        this.admin = Admin.create(config);
    }

    @Override
    public Health health() {
        try {
            var topics = admin.describeTopics(TOPICS).allTopicNames().get(4, TimeUnit.SECONDS);
            long tooFew = topics.values().stream()
                    .flatMap(topic -> topic.partitions().stream())
                    .filter(partition -> partition.isr().size() < MIN_IN_SYNC)
                    .count();
            return (tooFew == 0 ? Health.up() : Health.down())
                    .withDetail("underReplicatedPartitions", tooFew)
                    .build();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return Health.down(ex).build();
        } catch (Exception ex) {
            return Health.down(ex).build();
        }
    }

    @Override
    public void destroy() {
        admin.close(Duration.ofSeconds(2));
    }
}

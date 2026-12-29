package com.example.orderpipeline;

import com.example.orderpipeline.dlq.DeadLetterReplayEndpoint;
import com.example.orderpipeline.health.KafkaHealthIndicator;
import com.example.orderpipeline.model.OrderEvent;
import com.example.orderpipeline.model.OrderEventType;
import com.github.tomakehurst.wiremock.WireMockServer;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.actuate.health.Status;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * End to end: real (embedded) Kafka, real Redis in a container, WireMock as
 * the partner. Needs Docker.
 */
@SpringBootTest(properties = {"app.pipeline.max-attempts=2", "app.partner.read-timeout=1s",
        "app.partner.allowed-ids=healthy-duplicate,healthy-redis-down,healthy-isolated,healthy-replay,"
                + "failing-always,failing-negative,failing-isolated,hung-partner"})
@EmbeddedKafka(count = 3)
class OrderPipelineIntegrationTest {

    private static final GenericContainer<?> REDIS =
            new GenericContainer<>("redis:7.2-alpine").withExposedPorts(6379);
    private static final WireMockServer PARTNER = new WireMockServer(options().dynamicPort());
    private static final Duration TIMEOUT = Duration.ofSeconds(60);

    // Started once per JVM; Testcontainers removes Redis when the JVM exits.
    static {
        REDIS.start();
        PARTNER.start();
        PARTNER.stubFor(post(urlPathMatching("/healthy-.*/confirmations"))
                .willReturn(okJson("{\"confirmationId\":\"c-1\",\"status\":\"CONFIRMED\"}")));
        PARTNER.stubFor(post(urlPathMatching("/failing-.*/confirmations"))
                .willReturn(serverError()));
        PARTNER.stubFor(post(urlPathMatching("/hung-.*/confirmations"))
                .willReturn(ok().withFixedDelay(30_000)));
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", () -> System.getProperty("spring.embedded.kafka.brokers"));
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        registry.add("app.partner.base-url", PARTNER::baseUrl);
    }

    @Autowired KafkaTemplate<String, OrderEvent> kafka;
    @Autowired CircuitBreakerRegistry breakers;
    @Autowired EmbeddedKafkaBroker broker;
    @Autowired DeadLetterReplayEndpoint replay;
    @Autowired KafkaHealthIndicator kafkaHealth;

    @Test
    void duplicateDeliveryOfSameEventIsProcessedExactlyOnce() {
        var event = event("healthy-duplicate");
        send(event);
        send(event);

        var calls = postRequestedFor(urlEqualTo("/healthy-duplicate/confirmations"))
                .withHeader("Idempotency-Key", equalTo(event.eventId()));
        await().atMost(TIMEOUT).untilAsserted(() -> PARTNER.verify(1, calls));
        await().during(Duration.ofSeconds(5)).atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> PARTNER.verify(1, calls));
    }

    @Test
    void eventThatAlwaysFailsEndsUpOnDlqAfterMaxAttempts() {
        var event = event("failing-always");
        send(event);

        var dead = deadLetter(event.eventId());
        assertThat(header(dead, "x-failed-attempt")).isEqualTo("2");
        assertThat(header(dead, "x-failure-reason")).contains("PartnerUnavailableException");
    }

    @Test
    void hungPartnerIsCutOffByTheReadTimeout() {
        var event = event("hung-partner");
        send(event);

        // With 30s responses this only finishes in time if each call is cut off.
        assertThat(header(deadLetter(event.eventId()), "x-failure-reason"))
                .contains("PartnerUnavailableException");
    }

    @Test
    void redisRejectingWritesDoesNotDeadLetterHealthyEvents() throws Exception {
        var event = event("healthy-redis-down");
        var calls = postRequestedFor(urlEqualTo("/healthy-redis-down/confirmations"));
        REDIS.execInContainer("redis-cli", "config", "set", "maxmemory", "1");
        try {
            send(event);
            // Longer than the three quick retries other errors get.
            Thread.sleep(8_000);
            PARTNER.verify(0, calls);
        } finally {
            REDIS.execInContainer("redis-cli", "config", "set", "maxmemory", "0");
        }

        await().atMost(TIMEOUT).untilAsserted(() -> PARTNER.verify(1, calls));
    }

    @Test
    void negativeAttemptFromAProducerIsTreatedAsZero() {
        var id = UUID.randomUUID().toString();
        send(new OrderEvent(id, "order-" + id, "failing-negative", OrderEventType.BOOKING_CREATED,
                BigDecimal.TEN, "USD", Instant.now(), -5));

        assertThat(header(deadLetter(id), "x-failed-attempt")).isEqualTo("2");
    }

    @Test
    void replayedDeadLetterSucceedsOnceThePartnerRecovers() {
        var outage = PARTNER.stubFor(post(urlEqualTo("/healthy-replay/confirmations"))
                .atPriority(1).willReturn(serverError()));
        var event = event("healthy-replay");
        send(event);
        deadLetter(event.eventId());
        PARTNER.removeStub(outage);
        PARTNER.resetRequests();
        breakers.circuitBreaker("healthy-replay", "partnerService").reset();

        assertThat(replay.replay(null).replayed()).isPositive();

        await().atMost(TIMEOUT).untilAsserted(() -> PARTNER.verify(1,
                postRequestedFor(urlEqualTo("/healthy-replay/confirmations"))
                        .withHeader("Idempotency-Key", equalTo(event.eventId()))));
    }

    @Test
    void unknownPartnerIsDeadLetteredWithoutCallingItOrCreatingABreaker() {
        var event = event("not-on-the-list");
        send(event);

        var dead = deadLetter(event.eventId());
        assertThat(header(dead, "x-failed-attempt")).isEqualTo("0");
        assertThat(header(dead, "x-failure-reason")).contains("UnknownPartnerException");
        PARTNER.verify(0, postRequestedFor(urlEqualTo("/not-on-the-list/confirmations")));
        assertThat(breakers.getAllCircuitBreakers()).noneMatch(b -> b.getName().equals("not-on-the-list"));
    }

    @Test
    void healthReportsKafka() {
        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(kafkaHealth.health().getStatus()).isEqualTo(Status.UP));
    }

    @Test
    void oneFailingPartnerDoesNotOpenAnotherPartnersBreaker() {
        for (int i = 0; i < 12; i++) {
            send(event("failing-isolated"));
        }
        await().atMost(TIMEOUT).until(() -> breakers.circuitBreaker("failing-isolated", "partnerService")
                .getState() != CircuitBreaker.State.CLOSED);

        send(event("healthy-isolated"));

        await().atMost(TIMEOUT).untilAsserted(() ->
                PARTNER.verify(1, postRequestedFor(urlEqualTo("/healthy-isolated/confirmations"))));
        assertThat(breakers.circuitBreaker("healthy-isolated", "partnerService").getState())
                .isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void unreadableMessageGoesToDlqAndDoesNotBlockTheTopic() throws Exception {
        String junk = "not-json-" + UUID.randomUUID();
        try (var producer = new KafkaProducer<>(KafkaTestUtils.producerProps(broker),
                new StringSerializer(), new StringSerializer())) {
            producer.send(new ProducerRecord<>("order-events", 0, "k", junk)).get();
        }

        assertThat(deadLetter(junk).value()).isEqualTo(junk);
    }

    private static OrderEvent event(String partnerId) {
        String id = UUID.randomUUID().toString();
        return new OrderEvent(id, "order-" + id, partnerId, OrderEventType.BOOKING_CREATED,
                new BigDecimal("10.00"), "USD", Instant.now(), 0);
    }

    private void send(OrderEvent event) {
        kafka.send("order-events", event.orderId(), event).join();
    }

    private ConsumerRecord<String, String> deadLetter(String containing) {
        var props = KafkaTestUtils.consumerProps("dlq-" + UUID.randomUUID(), "false", broker);
        props.put("auto.offset.reset", "earliest");
        try (var consumer = new KafkaConsumer<>(props, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of("order-events.DLQ"));
            long deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(500))) {
                    if (record.value().contains(containing)) {
                        return record;
                    }
                }
            }
        }
        throw new AssertionError("nothing on the DLQ containing " + containing);
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }
}

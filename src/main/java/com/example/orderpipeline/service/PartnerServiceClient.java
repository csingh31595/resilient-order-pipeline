package com.example.orderpipeline.service;

import com.example.orderpipeline.model.OrderEvent;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.web.client.ClientHttpRequestFactories;
import org.springframework.boot.web.client.ClientHttpRequestFactorySettings;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.util.Set;

/**
 * Calls an external partner (GDS-style) system to confirm/settle an order.
 *
 * Each partnerId gets its own circuit breaker, so one degraded partner opens
 * only its own breaker (ADR-0004). All breakers share the settings in
 * application.yml under resilience4j.circuitbreaker.configs.partnerService,
 * and are wrapped in a bounded retry.
 *
 * eventId is sent as the Idempotency-Key header: a crash after the partner
 * confirms but before we record completion repeats the call, and only the
 * partner can recognise that repeat (ADR-0002).
 */
@Component
public class PartnerServiceClient {

    private static final Logger log = LoggerFactory.getLogger(PartnerServiceClient.class);
    private static final String CONFIG = "partnerService";

    private final RestClient restClient;
    private final Set<String> allowedIds;
    private final CircuitBreakerRegistry breakers;
    private final Retry retry;

    public PartnerServiceClient(
            RestClient.Builder restClientBuilder,
            @Value("${app.partner.base-url}") String baseUrl,
            @Value("${app.partner.connect-timeout}") Duration connectTimeout,
            @Value("${app.partner.read-timeout}") Duration readTimeout,
            @Value("${app.partner.allowed-ids}") Set<String> allowedIds,
            CircuitBreakerRegistry breakers,
            RetryRegistry retries
    ) {
        // Without these a hung partner could hold a call past the idempotency
        // claim TTL, letting a second attempt start alongside it (ADR-0005).
        this.restClient = restClientBuilder
                .baseUrl(baseUrl)
                .requestFactory(ClientHttpRequestFactories.get(ClientHttpRequestFactorySettings.DEFAULTS
                        .withConnectTimeout(connectTimeout)
                        .withReadTimeout(readTimeout)))
                .build();
        this.allowedIds = allowedIds;
        this.breakers = breakers;
        this.retry = retries.retry(CONFIG);
    }

    /**
     * Failures surface as PartnerUnavailableException so the consumer can
     * schedule a retry or route to the DLQ.
     */
    public PartnerConfirmation confirm(OrderEvent event) {
        // Checked first: each new id would otherwise create a breaker for good.
        if (!allowedIds.contains(event.partnerId())) {
            throw new UnknownPartnerException(event.partnerId());
        }
        CircuitBreaker breaker = breakers.circuitBreaker(event.partnerId(), CONFIG);
        try {
            return retry.executeSupplier(() -> breaker.executeSupplier(() -> call(event)));
        } catch (RuntimeException ex) {
            log.warn("Partner {} unavailable for order {} ({}): {}",
                    event.partnerId(), event.orderId(), ex.getClass().getSimpleName(), ex.getMessage());
            throw new PartnerUnavailableException(event.partnerId(), ex);
        }
    }

    private PartnerConfirmation call(OrderEvent event) {
        return restClient.post()
                .uri("/{partnerId}/confirmations", event.partnerId())
                .header("Idempotency-Key", event.eventId())
                .body(event)
                .retrieve()
                .body(PartnerConfirmation.class);
    }

    public record PartnerConfirmation(String confirmationId, String status) {}

    public static class UnknownPartnerException extends RuntimeException {
        public UnknownPartnerException(String partnerId) {
            super("Unknown partner: " + partnerId);
        }
    }

    public static class PartnerUnavailableException extends RuntimeException {
        public PartnerUnavailableException(String partnerId, Throwable cause) {
            super("Partner unavailable: " + partnerId, cause);
        }
    }
}

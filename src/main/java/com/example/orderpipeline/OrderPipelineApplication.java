package com.example.orderpipeline;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Entry point for the resilient order/booking pipeline.
 *
 * This service models the shape of a real high-volume booking/payment
 * pipeline (the kind supporting millions of transactions at 99.99%
 * availability): events arrive on Kafka, get deduplicated, processed,
 * and either acknowledged or routed to a dead-letter topic after
 * exhausting retries — all while downstream calls are protected by a
 * circuit breaker so a degraded partner service can't cascade into an
 * outage of this service.
 *
 * See docs/DESIGN.md for the full write-up of why things are built
 * this way, and docs/adr/ for the individual decisions.
 */
@SpringBootApplication
public class OrderPipelineApplication {
    public static void main(String[] args) {
        SpringApplication.run(OrderPipelineApplication.class, args);
    }
}

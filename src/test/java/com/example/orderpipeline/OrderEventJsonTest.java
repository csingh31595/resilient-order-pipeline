package com.example.orderpipeline;

import com.example.orderpipeline.model.OrderEvent;
import com.example.orderpipeline.model.OrderEventType;
import org.junit.jupiter.api.Test;
import org.springframework.http.converter.json.Jackson2ObjectMapperBuilder;

import java.math.BigDecimal;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

/** The partner call and the retry/DLQ topics all send OrderEvent as JSON. */
class OrderEventJsonTest {

    @Test
    void survivesAJsonRoundTrip() throws Exception {
        var mapper = Jackson2ObjectMapperBuilder.json().build();
        var event = new OrderEvent("evt-1", "order-1", "partner-1", OrderEventType.BOOKING_CREATED,
                new BigDecimal("100.00"), "USD", Instant.parse("2026-01-01T00:00:00Z"), 2);

        var copy = mapper.readValue(mapper.writeValueAsString(event), OrderEvent.class);

        assertThat(copy).usingRecursiveComparison().isEqualTo(event);
    }
}

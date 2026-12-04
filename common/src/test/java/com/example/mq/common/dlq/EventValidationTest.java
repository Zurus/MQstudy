package com.example.mq.common.dlq;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit-тесты EventValidation (схема/бизнес проверки pipeline'а, этап 8C).
 */
class EventValidationTest {

    @Test
    void required_nullOrBlank_reportsField() {
        assertThat(EventValidation.required("eventId", null)).isEqualTo("missing required field: eventId");
        assertThat(EventValidation.required("productId", "  ")).isEqualTo("blank required field: productId");
        assertThat(EventValidation.required("orderId", "o-1")).isNull();
        assertThat(EventValidation.required("eventId", java.util.UUID.randomUUID())).isNull();
    }

    @Test
    void positiveIfPresent_nullIsOk_nonPositiveFails() {
        assertThat(EventValidation.positiveIfPresent("quantity", null)).isNull();
        assertThat(EventValidation.positiveIfPresent("quantity", 1)).isNull();
        assertThat(EventValidation.positiveIfPresent("quantity", 0))
                .isEqualTo("field quantity must be > 0 (got 0)");
        assertThat(EventValidation.positiveIfPresent("quantity", -2))
                .isEqualTo("field quantity must be > 0 (got -2)");
    }

    @Test
    void nonNegativeIfPresent_negativeFails() {
        assertThat(EventValidation.nonNegativeIfPresent("amount", null)).isNull();
        assertThat(EventValidation.nonNegativeIfPresent("amount", BigDecimal.ZERO)).isNull();
        assertThat(EventValidation.nonNegativeIfPresent("amount", new BigDecimal("-0.01")))
                .startsWith("field amount must be >= 0");
    }

    @Test
    void first_returnsFirstNonNullOrNull() {
        assertThat(EventValidation.first(null, "b", "c")).isEqualTo("b");
        assertThat(EventValidation.first(null, null)).isNull();
    }

    /**
     * DlqRecord: eventId из тела; для non-JSON poison — id "topic:offset";
     * source-topic из заголовка (или восстановлен из имени DLT);
     * x-dl-* заголовки в headers() не попадают.
     */
    @Test
    void dlqRecord_fromConsumerRecord() {
        ObjectMapper json = new ObjectMapper();
        String body = "{\"eventId\":\"e-123\",\"orderId\":\"o-1\"}";
        ConsumerRecord<String, String> rec =
                new ConsumerRecord<>("orders.events.dlt", 0, 7L, "o-1", body);
        rec.headers().add("x-event-type", "OrderCreated".getBytes(StandardCharsets.UTF_8));
        rec.headers().add("x-dl-source-topic", "orders.events".getBytes(StandardCharsets.UTF_8));
        rec.headers().add("x-dl-reason", "RETRY_EXHAUSTED: db down".getBytes(StandardCharsets.UTF_8));

        DlqRecord r = DlqRecord.from(rec, json, "orders.events.dlt", java.util.Set.of());
        assertThat(r.eventId()).isEqualTo("e-123");
        assertThat(r.eventType()).isEqualTo("OrderCreated");
        assertThat(r.key()).isEqualTo("o-1");
        assertThat(r.sourceTopic()).isEqualTo("orders.events");
        assertThat(r.reasonCode()).isEqualTo("RETRY_EXHAUSTED");
        assertThat(r.value()).isEqualTo(body);
        // x-dl-* не в «исходных» заголовках
        assertThat(r.headers()).extracting(org.apache.kafka.common.header.Header::key)
                .containsExactly("x-event-type");

        // non-JSON poison: eventId = topic:offset
        ConsumerRecord<String, String> poison =
                new ConsumerRecord<>("orders.events.dlt", 1, 3L, "o-2", "{broken");
        poison.headers().add("x-dl-reason", "INVALID_JSON: x".getBytes(StandardCharsets.UTF_8));
        DlqRecord p = DlqRecord.from(poison, json, "orders.events.dlt", java.util.Set.of("x"));
        assertThat(p.eventId()).isEqualTo("orders.events.dlt:3");
        // source-topic восстановлен из имени DLT
        assertThat(p.sourceTopic()).isEqualTo("orders.events");

        // флаг replayed
        DlqRecord replayed = DlqRecord.from(rec, json, "orders.events.dlt", java.util.Set.of("e-123"));
        assertThat(replayed.replayed()).isTrue();
    }

    @Test
    void dlqReasons_codeOf() {
        assertThat(DlqReasons.codeOf("RETRY_EXHAUSTED: db down")).isEqualTo("RETRY_EXHAUSTED");
        assertThat(DlqReasons.codeOf("INVALID_JSON")).isEqualTo("INVALID_JSON");
        assertThat(DlqReasons.codeOf("")).isNull();
        assertThat(DlqReasons.codeOf(null)).isNull();
    }
}

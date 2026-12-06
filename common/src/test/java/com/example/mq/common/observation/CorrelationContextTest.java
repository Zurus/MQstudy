package com.example.mq.common.observation;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.RabbitConstants;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageProperties;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Этап 9: unit-тесты CorrelationContext — извлечение correlationId из
 * Kafka/Rabbit-сообщений и MDC-жизненный цикл (begin/end/current).
 *
 * <p>Правила извлечения:
 * <ul>
 *   <li>Kafka — заголовок {@code x-correlation-id} ПЕРВИЧЕН, поле JSON —
 *       fallback (для сообщений старых/внешних продюсеров без заголовка);</li>
 *   <li>RabbitMQ — AMQP-заголовок {@code correlationId} ПЕРВИЧЕН, JSON —
 *       fallback;</li>
 *   <li>fromJson — lenient: битый/пустой JSON — null (извлечение id не
 *       должно ломать обработку сообщения).</li>
 * </ul>
 */
class CorrelationContextTest {

    @AfterEach
    void cleanMdc() {
        CorrelationContext.end();
    }

    // ==================== fromKafka ====================

    @Test
    void fromKafka_headerWins() {
        var headers = new RecordHeaders();
        headers.add(KafkaConstants.CORRELATION_ID_HEADER,
                "cid-header".getBytes(StandardCharsets.UTF_8));

        assertThat(CorrelationContext.fromKafka(headers,
                "{\"correlationId\":\"cid-json\"}")).isEqualTo("cid-header");
    }

    @Test
    void fromKafka_noHeader_fallsBackToEnvelopeJson() {
        var headers = new RecordHeaders();
        String body = "{\"eventId\":\"e1\",\"correlationId\":\"cid-json\",\"payload\":{}}";

        assertThat(CorrelationContext.fromKafka(headers, body)).isEqualTo("cid-json");
    }

    @Test
    void fromKafka_noHeaderNoJson_null() {
        assertThat(CorrelationContext.fromKafka(new RecordHeaders(),
                "{\"orderId\":\"o1\"}")).isNull();
        assertThat(CorrelationContext.fromKafka(null, null)).isNull();
    }

    // ==================== fromRabbit ====================

    private Message rabbitMessage(String json, Object... headerKv) {
        MessageProperties props = new MessageProperties();
        for (int i = 0; i < headerKv.length; i += 2) {
            props.setHeader((String) headerKv[i], headerKv[i + 1]);
        }
        return MessageBuilder.withBody(
                json == null ? new byte[0] : json.getBytes(StandardCharsets.UTF_8))
                .andProperties(props).build();
    }

    @Test
    void fromRabbit_amqpHeaderWins() {
        Message m = rabbitMessage("{\"correlationId\":\"cid-json\"}",
                RabbitConstants.CORRELATION_ID_HEADER, "cid-header");

        assertThat(CorrelationContext.fromRabbit(m)).isEqualTo("cid-header");
    }

    @Test
    void fromRabbit_noHeader_fallsBackToJson() {
        Message m = rabbitMessage("{\"correlationId\":\"cid-json\"}");

        assertThat(CorrelationContext.fromRabbit(m)).isEqualTo("cid-json");
    }

    @Test
    void fromRabbit_nothing_null() {
        assertThat(CorrelationContext.fromRabbit(rabbitMessage("{\"a\":1}"))).isNull();
        assertThat(CorrelationContext.fromRabbit(rabbitMessage(null))).isNull();
    }

    // ==================== fromJson (lenient) ====================

    @Test
    void fromJson_brokenOrEmptyJson_nullNotException() {
        assertThat(CorrelationContext.fromJson("{not json")).isNull();
        assertThat(CorrelationContext.fromJson("")).isNull();
        assertThat(CorrelationContext.fromJson("   ")).isNull();
        assertThat(CorrelationContext.fromJson(null)).isNull();
        // поле не строка — тоже null
        assertThat(CorrelationContext.fromJson("{\"correlationId\":42}")).isNull();
    }

    // ==================== MDC lifecycle ====================

    @Test
    void mdc_beginEndCurrent() {
        assertThat(CorrelationContext.current()).isNull();

        CorrelationContext.begin("cid-1");
        assertThat(CorrelationContext.current()).isEqualTo("cid-1");
        // замена значения (повторный begin) — тоже ок
        CorrelationContext.begin("cid-2");
        assertThat(CorrelationContext.current()).isEqualTo("cid-2");

        CorrelationContext.end();
        assertThat(CorrelationContext.current()).isNull();
    }

    @Test
    void mdc_beginWithNullOrBlank_doesNotTouchMdc() {
        CorrelationContext.begin(null);
        assertThat(CorrelationContext.current()).isNull();
        CorrelationContext.begin("  ");
        assertThat(CorrelationContext.current()).isNull();
    }
}

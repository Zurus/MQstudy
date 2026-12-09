package com.example.mq.order.events;

import com.example.mq.common.EventContracts;
import com.example.mq.common.KafkaConstants;
import com.example.mq.common.OrderConfirmedEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.metrics.ProducerMetrics;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.math.BigDecimal;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Контрактный тест ПРОДЮСЕРА (этап 8D, contract test
 * «producer publishes expected structure»):
 *
 * <ul>
 *   <li>тело сообщения в {@code orders.events} — конверт
 *       {@code {eventId, eventType, eventVersion, occurredAt,
 *       correlationId, payload}} — и только он; данные события —
 *       внутри payload, мета-поля не продублированы;</li>
 *   <li>заголовок {@code x-event-type} совпадает с eventType конверта;</li>
 *   <li>новый тип события OrderConfirmed публикуется с v1;</li>
 *   <li>брокер не подтвердил — EventPublishException (relay повторит
 *       с backoff, guarantee из этапа 5 сохраняется).</li>
 * </ul>
 *
 * <p>Этап 9: заголовок {@code x-correlation-id} = correlationId события;
 * метрика mq.producer.messages.sent растёт ТОЛЬКО после подтверждения
 * брокера (неподтверждённая публикация не считается «отправленной»).
 *
 * <p>Контрактная пара consumer-ов — EventEnvelopeCodecTest (common):
 * читает текущую и предыдущие версии, отклоняет несовместимые.
 */
@ExtendWith(MockitoExtension.class)
class KafkaOrderEventPublisherTest {

    private static final UUID ORDER_ID =
            UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");

    @Mock
    private KafkaTemplate<String, String> kafka;

    private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    /** Этап 9: метрики продюсера на простом реестре (без Spring). */
    private final SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    private final ProducerMetrics producerMetrics =
            new ProducerMetrics(meterRegistry, "order-service");
    private KafkaOrderEventPublisher publisher;

    @BeforeEach
    void setUp() {
        publisher = new KafkaOrderEventPublisher(kafka, mapper, producerMetrics);
    }

    @SuppressWarnings("unchecked")
    private void stubAck() {
        when(kafka.send(any(ProducerRecord.class))).thenReturn(
                CompletableFuture.completedFuture(new SendResult<String, String>(
                        new ProducerRecord<>(KafkaConstants.ORDERS_EVENTS_TOPIC, "k", "v"),
                        new RecordMetadata(new TopicPartition(KafkaConstants.ORDERS_EVENTS_TOPIC, 0),
                                0L, 0, 0L, 0, 0))));
    }

    private static String header(ProducerRecord<String, String> rec, String name) {
        org.apache.kafka.common.header.Header h = rec.headers().lastHeader(name);
        return h == null ? "" : new String(h.value());
    }

    @Test
    void send_orderCreated_publishesExpectedEnvelopeStructure() throws Exception {
        stubAck();
        OrderCreatedEvent event = OrderCreatedEvent.forOrder(
                ORDER_ID, "customer-1", new BigDecimal("123.45"),
                "product-1", 2, "web", "corr-42");

        publisher.send(event);

        ArgumentCaptor<ProducerRecord<String, String>> cap =
                ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka).send(cap.capture());
        ProducerRecord<String, String> rec = cap.getValue();

        // адресация: топик, key = orderId, заголовки x-event-type + x-correlation-id
        assertThat(rec.topic()).isEqualTo(KafkaConstants.ORDERS_EVENTS_TOPIC);
        assertThat(rec.key()).isEqualTo(ORDER_ID.toString());
        assertThat(header(rec, KafkaConstants.EVENT_TYPE_HEADER)).isEqualTo("OrderCreated");
        // Этап 9: сквозной id сценария в заголовке (consumer читает его до JSON)
        assertThat(header(rec, KafkaConstants.CORRELATION_ID_HEADER)).isEqualTo("corr-42");
        // Этап 9: подтверждённая публикация — метрика «отправлено» выросла
        assertThat(producerMetrics.totalSent()).isEqualTo(1);

        // тело — ТОЛЬКО конверт из 6 полей, данные — внутри payload
        JsonNode env = mapper.readTree(rec.value());
        assertThat(env.fieldNames()).toIterable().containsExactlyInAnyOrder(
                "eventId", "eventType", "eventVersion", "occurredAt",
                "correlationId", "payload");
        assertThat(env.get("eventId").asText()).isEqualTo(event.eventId().toString());
        assertThat(env.get("eventType").asText()).isEqualTo("OrderCreated");
        assertThat(env.get("eventVersion").asInt())
                .isEqualTo(EventContracts.ORDER_CREATED.currentVersion());
        assertThat(env.get("occurredAt").asText()).isEqualTo(event.occurredAt().toString());
        assertThat(env.get("correlationId").asText()).isEqualTo("corr-42");
        JsonNode payload = env.get("payload");
        assertThat(payload.get("orderId").asText()).isEqualTo(ORDER_ID.toString());
        assertThat(payload.get("channel").asText()).isEqualTo("web");
        assertThat(payload.get("quantity").asInt()).isEqualTo(2);
        assertThat(payload.has("eventId")).isFalse();
        assertThat(payload.has("eventVersion")).isFalse();
    }

    @Test
    void send_orderConfirmed_newEventTypeWithVersion1() throws Exception {
        stubAck();
        OrderConfirmedEvent event = OrderConfirmedEvent.forOrder(ORDER_ID, "corr-42");

        publisher.send(event);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, String>> cap =
                ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka).send(cap.capture());
        ProducerRecord<String, String> rec = cap.getValue();

        assertThat(header(rec, KafkaConstants.EVENT_TYPE_HEADER)).isEqualTo("OrderConfirmed");
        JsonNode env = mapper.readTree(rec.value());
        assertThat(env.get("eventType").asText()).isEqualTo("OrderConfirmed");
        assertThat(env.get("eventVersion").asInt()).isEqualTo(1);
        assertThat(env.get("payload").get("orderId").asText()).isEqualTo(ORDER_ID.toString());
    }

    @Test
    void send_brokerNotAcknowledged_throwsEventPublishException() {
        // delivery timeout — событие НЕ закоммичено в Kafka: relay повторит
        when(kafka.send(any(ProducerRecord.class))).thenReturn(
                CompletableFuture.failedFuture(new TimeoutException("delivery timeout")));

        OrderCreatedEvent event = OrderCreatedEvent.forOrder(
                ORDER_ID, "customer-1", new BigDecimal("10.00"), "corr-1");

        assertThatThrownBy(() -> publisher.send(event))
                .isInstanceOf(EventPublishException.class)
                .hasMessageContaining("not acknowledged by broker");
        // Этап 9: неподтверждённая публикация — НЕ «отправлено»: метрика не растёт
        assertThat(producerMetrics.totalSent()).isZero();
    }
}

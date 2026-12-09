package com.example.mq.common.dlq;

import com.example.mq.common.EventEnvelopeCodec;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.KafkaConstants;
import com.example.mq.common.MqProperties;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.common.observation.CorrelationContext;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.MDC;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.SendResult;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit-тесты KafkaConsumerPipeline (этап 8C) — единая линия обработки
 * poison/DLQ/retry для всех Kafka-consumer'ов:
 *
 * <ul>
 *   <li>успех -> handler, SUCCESS-метрика, ack, DLT не трогается;</li>
 *   <li>invalid JSON -> DLT (INVALID_JSON), handler не запускается, ack;</li>
 *   <li>schema violation -> DLT (SCHEMA_VIOLATION);</li>
 *   <li>business rule violation -> DLT (BUSINESS_RULE_VIOLATION);</li>
 *   <li>unknown event type -> DLT (UNKNOWN_EVENT_TYPE) + ack;</li>
 *   <li>known-but-not-for-me -> skip: ack, без DLT, SKIPPED-метрика;</li>
 *   <li>transient -> ровно max-retries повторов, затем DLT (RETRY_EXHAUSTED);</li>
 *   <li>non-retryable -> сразу DLT (NON_RETRYABLE), без retry;</li>
 *   <li>unexpected (NPE) -> DLT (UNEXPECTED);</li>
 *   <li>DataAccessException / EventPublishException -> как transient;</li>
 *   <li>DLT не подтверждена -> НЕ ack (redelivery); после N неудач -> drop +
 *       ack (партиция не блокируется);</li>
 *   <li>DLT-запись несёт исходные заголовки (x-event-type) + x-dl-* —
 *       это нужно replay.
 * </ul>
 *
 * <p>Этап 8D (processVersioned — формат конверта + проверка версии):
 * <ul>
 *   <li>конверт текущей версии (OrderCreated v3, с channel) -> handler, ack;</li>
 *   <li>конверт предыдущей версии (v2, без channel) -> handler
 *       (backward compatibility);</li>
 *   <li>плоский legacy-JSON эпохи 5-8C (без payload, без eventVersion) ->
 *       handler (старые сообщения в топиках/DLQ читаются);</li>
 *   <li>неизвестная/несовместимая eventVersion (v99) -> REJECT: DLQ
 *       (UNSUPPORTED_EVENT_VERSION), handler не запускается, ack после DLT;</li>
 *   <li>нарушение контракта конверта (нет eventId / eventType не совпадает
 *       с заголовком) -> DLQ (SCHEMA_VIOLATION);</li>
 *   <li>битое тело конверта (не JSON / payload не объект) -> DLQ
 *       (INVALID_JSON);</li>
 *   <li>payload не по классу схемы -> DLQ (SCHEMA_VIOLATION).</li>
 * </ul>
 */
@ExtendWith(MockitoExtension.class)
class KafkaConsumerPipelineTest {

    @Mock
    private KafkaTemplate<String, String> kafka;

    @Mock
    private Acknowledgment ack;

    private final ObjectMapper objectMapper = EventEnvelopeCodec.defaultMapper();
    private final MqProperties properties = new MqProperties();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final DlqMetrics metrics = new DlqMetrics(registry);

    private KafkaConsumerPipeline pipeline;

    private final String topic = KafkaConstants.ORDERS_EVENTS_TOPIC;
    private final String dlt = KafkaConstants.ORDERS_EVENTS_DLT;
    private final String key = "order-1";

    private record Sample(String eventId, String orderId) {
    }

    @BeforeEach
    void setUp() {
        properties.getRetry().setMaxRetries(2);
        properties.getRetry().setBackoffBase(java.time.Duration.ofMillis(1));
        properties.getDlt().setMaxPublishFailures(3);
        pipeline = new KafkaConsumerPipeline(kafka, properties, metrics, dlt, objectMapper);
        lenient().when(kafka.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(
                        org.mockito.Mockito.mock(SendResult.class)));
    }

    private ConsumerRecord<String, String> record(String type, String value) {
        ConsumerRecord<String, String> r =
                new ConsumerRecord<>(topic, 0, 0L, key, value);
        r.headers().add(KafkaConstants.EVENT_TYPE_HEADER,
                type.getBytes(StandardCharsets.UTF_8));
        return r;
    }

    private ProducerRecord<String, String> captureDlt() {
        ArgumentCaptor<ProducerRecord<String, String>> captor =
                ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka).send(captor.capture());
        return captor.getValue();
    }

    private static String reason(ProducerRecord<String, String> dl) {
        var h = dl.headers().lastHeader(KafkaConstants.DL_REASON_HEADER);
        return h == null ? "" : new String(h.value(), StandardCharsets.UTF_8);
    }

    // ============================ ТЕСТЫ ============================

    @Test
    void success_handlerRuns_ackNoDlt() {
        ConsumerRecord<String, String> r = record("OrderCreated",
                "{\"eventId\":\"e1\",\"orderId\":\"o1\"}");
        StringBuilder seen = new StringBuilder();
        pipeline.process(r, ack, "OrderCreated",
                json -> objectMapper.readValue(json, Sample.class),
                e -> EventValidation.first(EventValidation.required("eventId", e.eventId())),
                null,
                e -> seen.append(e.orderId()));

        assertThat(seen.toString()).isEqualTo("o1");
        verify(ack).acknowledge();
        verify(kafka, never()).send(any(ProducerRecord.class));
        assertThat(metrics.processedCount(topic, DlqMetrics.Outcome.SUCCESS)).isEqualTo(1);
        assertThat(metrics.dlqEvents(dlt)).isZero();
    }

    @Test
    void invalidJson_goesToDlt_handlerNotInvoked() {
        ConsumerRecord<String, String> r = record("OrderCreated", "{this is not json");
        var handlerCalls = new java.util.concurrent.atomic.AtomicInteger();
        pipeline.process(r, ack, "OrderCreated",
                json -> objectMapper.readValue(json, Sample.class),
                null, null,
                e -> handlerCalls.incrementAndGet());

        assertThat(handlerCalls.get()).isZero();
        verify(ack).acknowledge();
        ProducerRecord<String, String> dl = captureDlt();
        assertThat(dl.topic()).isEqualTo(dlt);
        assertThat(reason(dl).startsWith(DlqReasons.INVALID_JSON)).isTrue();
        // исходное тело и исходный тип сохранены (для replay)
        assertThat(dl.value()).isEqualTo("{this is not json");
        assertThat(new String(dl.headers().lastHeader(KafkaConstants.EVENT_TYPE_HEADER).value()))
                .isEqualTo("OrderCreated");
        assertThat(new String(dl.headers().lastHeader(KafkaConstants.DL_SOURCE_TOPIC_HEADER).value()))
                .isEqualTo(topic);
        assertThat(metrics.dlqEvents(dlt)).isEqualTo(1);
    }

    @Test
    void schemaViolation_missingRequiredField_goesToDlt() {
        ConsumerRecord<String, String> r = record("OrderCreated",
                "{\"eventId\":null,\"orderId\":\"o1\"}");
        var handlerCalls = new java.util.concurrent.atomic.AtomicInteger();
        pipeline.process(r, ack, "OrderCreated",
                json -> objectMapper.readValue(json, Sample.class),
                e -> EventValidation.first(
                        EventValidation.required("eventId", e.eventId()),
                        EventValidation.required("orderId", e.orderId())),
                null,
                e -> handlerCalls.incrementAndGet());

        assertThat(handlerCalls.get()).isZero();
        verify(ack).acknowledge();
        assertThat(reason(captureDlt()).startsWith(DlqReasons.SCHEMA_VIOLATION)).isTrue();
    }

    @Test
    void businessRuleViolation_goesToDlt() {
        ConsumerRecord<String, String> r = record("OrderCreated",
                "{\"eventId\":\"e1\",\"orderId\":\"o1\",\"qty\":0}");
        pipeline.process(r, ack, "OrderCreated",
                json -> objectMapper.readTree(json).get("qty").asInt(),
                null,
                qty -> EventValidation.positiveIfPresent("quantity", qty),
                qty -> {
                });

        verify(ack).acknowledge();
        assertThat(reason(captureDlt()).startsWith(DlqReasons.BUSINESS_RULE_VIOLATION)).isTrue();
    }

    @Test
    void unknownEventType_goesToDltAndAck() {
        ConsumerRecord<String, String> r = record("TotallyNewEvent",
                "{\"whatever\":1}");
        pipeline.unknownEventType(r, ack, "TotallyNewEvent");

        verify(ack).acknowledge();
        assertThat(reason(captureDlt()).startsWith(DlqReasons.UNKNOWN_EVENT_TYPE)).isTrue();
    }

    @Test
    void knownTypeNotForMe_skipsWithoutDlt() {
        ConsumerRecord<String, String> r = record("OrderPaid", "{}");
        pipeline.skip(r, ack);

        verify(ack).acknowledge();
        verify(kafka, never()).send(any(ProducerRecord.class));
        assertThat(metrics.processedCount(topic, DlqMetrics.Outcome.SKIPPED)).isEqualTo(1);
    }

    @Test
    void transient_retriesExhausted_goesToDltAfterMaxAttempts() {
        ConsumerRecord<String, String> r = record("OrderCreated",
                "{\"eventId\":\"e1\",\"orderId\":\"o1\"}");
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        pipeline.process(r, ack, "OrderCreated",
                json -> objectMapper.readValue(json, Sample.class),
                null, null,
                e -> {
                    attempts.incrementAndGet();
                    throw new TransientException("db down");
                });

        // 1st + maxRetries=2 повтора = 3 попытки, затем DLT
        assertThat(attempts.get()).isEqualTo(3);
        verify(ack).acknowledge();
        assertThat(reason(captureDlt()).startsWith(DlqReasons.RETRY_EXHAUSTED)).isTrue();
        assertThat(metrics.processedCount(topic, DlqMetrics.Outcome.SUCCESS)).isZero();
    }

    @Test
    void transient_recoversOnRetry_success() {
        ConsumerRecord<String, String> r = record("OrderCreated",
                "{\"eventId\":\"e1\",\"orderId\":\"o1\"}");
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        pipeline.process(r, ack, "OrderCreated",
                json -> objectMapper.readValue(json, Sample.class),
                null, null,
                e -> {
                    if (attempts.incrementAndGet() == 1) {
                        throw new TransientException("blip");
                    }
                });

        assertThat(attempts.get()).isEqualTo(2);
        verify(ack).acknowledge();
        verify(kafka, never()).send(any(ProducerRecord.class));
        assertThat(metrics.processedCount(topic, DlqMetrics.Outcome.SUCCESS)).isEqualTo(1);
    }

    @Test
    void nonRetryable_goesToDltImmediatelyWithoutRetries() {
        ConsumerRecord<String, String> r = record("OrderCreated",
                "{\"eventId\":\"e1\",\"orderId\":\"o1\"}");
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        pipeline.process(r, ack, "OrderCreated",
                json -> objectMapper.readValue(json, Sample.class),
                null, null,
                e -> {
                    attempts.incrementAndGet();
                    throw new NonRetryableException("gateway declined");
                });

        assertThat(attempts.get()).isEqualTo(1); // без retry
        verify(ack).acknowledge();
        assertThat(reason(captureDlt()).startsWith(DlqReasons.NON_RETRYABLE)).isTrue();
    }

    @Test
    void unexpectedError_goesToDltAsUnexpected() {
        ConsumerRecord<String, String> r = record("OrderCreated",
                "{\"eventId\":\"e1\",\"orderId\":\"o1\"}");
        pipeline.process(r, ack, "OrderCreated",
                json -> objectMapper.readValue(json, Sample.class),
                null, null,
                e -> {
                    throw new NullPointerException("bug");
                });

        verify(ack).acknowledge();
        assertThat(reason(captureDlt()).startsWith(DlqReasons.UNEXPECTED)).isTrue();
    }

    @Test
    void dataAccessException_treatedAsTransient() {
        ConsumerRecord<String, String> r = record("OrderCreated",
                "{\"eventId\":\"e1\",\"orderId\":\"o1\"}");
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        pipeline.process(r, ack, "OrderCreated",
                json -> objectMapper.readValue(json, Sample.class),
                null, null,
                e -> {
                    attempts.incrementAndGet();
                    throw new CannotAcquireLockException("lock");
                });

        assertThat(attempts.get()).isEqualTo(3); // 1 + 2 retry
        assertThat(reason(captureDlt()).startsWith(DlqReasons.RETRY_EXHAUSTED)).isTrue();
    }

    @Test
    void eventPublishException_treatedAsTransient() {
        ConsumerRecord<String, String> r = record("OrderCreated",
                "{\"eventId\":\"e1\",\"orderId\":\"o1\"}");
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        pipeline.process(r, ack, "OrderCreated",
                json -> objectMapper.readValue(json, Sample.class),
                null, null,
                e -> {
                    attempts.incrementAndGet();
                    throw new EventPublishException("no confirm");
                });

        assertThat(attempts.get()).isEqualTo(3);
        assertThat(reason(captureDlt()).startsWith(DlqReasons.RETRY_EXHAUSTED)).isTrue();
    }

    @Test
    void dltPublishFails_redeliversUntilLimitThenDrops() {
        ConsumerRecord<String, String> r = record("OrderCreated", "{broken");
        doThrow(new RuntimeException("broker down"))
                .when(kafka).send(any(ProducerRecord.class));

        // попытка 1: DLT упала -> НЕ ack (redelivery)
        pipeline.process(r, ack, "OrderCreated",
                json -> objectMapper.readValue(json, Sample.class),
                null, null, e -> {
                });
        verify(ack, never()).acknowledge();

        // попытка 2: та же
        pipeline.process(r, ack, "OrderCreated",
                json -> objectMapper.readValue(json, Sample.class),
                null, null, e -> {
                });
        verify(ack, never()).acknowledge();

        // попытка 3: лимит (maxPublishFailures=3) исчерпан -> drop + ack
        pipeline.process(r, ack, "OrderCreated",
                json -> objectMapper.readValue(json, Sample.class),
                null, null, e -> {
                });
        verify(ack, times(1)).acknowledge();
        assertThat(metrics.dropped(dlt)).isEqualTo(1);

        // попытка 4: счётчик сброслен — снова «красная запись» (1/3, no ack),
        // но drop по этой записи уже учтён
        pipeline.process(r, ack, "OrderCreated",
                json -> objectMapper.readValue(json, Sample.class),
                null, null, e -> {
                });
        verify(ack, times(1)).acknowledge();
        // каждая неудачная классификация считается dlq-событием
        assertThat(metrics.dlqEvents(dlt)).isEqualTo(4);
    }

    @Test
    void dltPublishSucceedsAfterFailure_recoversNormally() {
        ConsumerRecord<String, String> r = record("OrderCreated", "{broken");
        doThrow(new RuntimeException("broker down"))
                .doAnswer(inv -> CompletableFuture.completedFuture(
                        org.mockito.Mockito.mock(SendResult.class)))
                .when(kafka).send(any(ProducerRecord.class));

        // попытка 1: DLT упала -> no ack
        pipeline.process(r, ack, "OrderCreated",
                json -> objectMapper.readValue(json, Sample.class),
                null, null, e -> {
                });
        verify(ack, never()).acknowledge();

        // попытка 2: DLT жива -> ack
        pipeline.process(r, ack, "OrderCreated",
                json -> objectMapper.readValue(json, Sample.class),
                null, null, e -> {
                });
        verify(ack, times(1)).acknowledge();
        assertThat(metrics.dropped(dlt)).isZero();
    }

    @Test
    void dlqMetrics_errorRate_andDuplicates() {
        // 4 принятых: 2 success, 1 duplicate, 1 skipped; 1 dlq
        metrics.recordProcessed(topic, DlqMetrics.Outcome.SUCCESS);
        metrics.recordProcessed(topic, DlqMetrics.Outcome.SUCCESS);
        metrics.recordProcessed(topic, DlqMetrics.Outcome.DUPLICATE);
        metrics.recordProcessed(topic, DlqMetrics.Outcome.SKIPPED);
        metrics.recordDlq(dlt, DlqReasons.INVALID_JSON);

        assertThat(metrics.errorRate(topic)).isEqualByComparingTo("0.2500");
        assertThat(metrics.processedCount(topic, DlqMetrics.Outcome.DUPLICATE)).isEqualTo(1);
        assertThat(metrics.processedTotal(topic)).isEqualTo(4);
        assertThat(metrics.errorRate("empty.topic")).isEqualByComparingTo("0");
    }

    // ==================== ЭТАП 8D: processVersioned ====================

    private static String envelopeJson(String type, Integer version, String payload) {
        StringBuilder sb = new StringBuilder("{");
        sb.append("\"eventId\":\"11111111-1111-1111-1111-111111111111\",");
        sb.append("\"eventType\":\"").append(type).append("\",");
        if (version != null) {
            sb.append("\"eventVersion\":").append(version).append(",");
        }
        sb.append("\"occurredAt\":\"2026-12-05T10:00:00Z\",");
        sb.append("\"correlationId\":\"corr-8d\",");
        sb.append("\"payload\":").append(payload);
        sb.append("}");
        return sb.toString();
    }

    @Test
    void processVersioned_currentVersionEnvelope_handlerRuns() throws Exception {
        // producer публикует конверт текущей версии (v3, c channel)
        OrderCreatedEvent v3 = OrderCreatedEvent.forOrder(
                UUID.fromString("11111111-1111-1111-1111-111111111111"),
                "customer-1", new java.math.BigDecimal("100.00"),
                "product-1", 1, "web", "corr-8d");
        String value = new EventEnvelopeCodec(objectMapper)
                .encode("OrderCreated", v3);
        ConsumerRecord<String, String> r = record("OrderCreated", value);

        StringBuilder seen = new StringBuilder();
        pipeline.processVersioned(r, ack, "OrderCreated", OrderCreatedEvent.class,
                e -> EventValidation.first(
                        EventValidation.required("eventId", e.eventId()),
                        EventValidation.required("orderId", e.orderId())),
                null,
                e -> seen.append(e.orderId()).append("/").append(e.channel()));

        assertThat(seen.toString()).isEqualTo(v3.orderId() + "/web");
        verify(ack).acknowledge();
        verify(kafka, never()).send(any(ProducerRecord.class));
        assertThat(metrics.processedCount(topic, DlqMetrics.Outcome.SUCCESS)).isEqualTo(1);
    }

    @Test
    void processVersioned_previousVersionWithoutNewField_isProcessed() {
        // v2: без channel (опциональное поле добавлено в v3) — старый producer
        String value = "{\"eventId\":\"22222222-2222-2222-2222-222222222222\",\"eventType\":\"OrderCreated\",\"eventVersion\":2,"
                + "\"occurredAt\":\"2026-12-05T10:00:00Z\",\"correlationId\":\"corr-8d\","
                + "\"payload\":{\"orderId\":\"66666666-6666-6666-6666-666666666666\",\"customerId\":\"c1\",\"amount\":100.00,"
                + "\"productId\":\"product-1\",\"quantity\":1}}";
        ConsumerRecord<String, String> r = record("OrderCreated", value);

        StringBuilder seen = new StringBuilder();
        pipeline.processVersioned(r, ack, "OrderCreated", OrderCreatedEvent.class,
                null, null,
                e -> seen.append(e.eventVersion()).append(":").append(e.channel()));

        // consumer читает предыдущую версию: channel отсутствует (null),
        // событие обработано как текущее
        assertThat(seen.toString()).isEqualTo("2:null");
        verify(ack).acknowledge();
        verify(kafka, never()).send(any(ProducerRecord.class));
    }

    @Test
    void processVersioned_oldestVersion_v1_isProcessed() {
        // v1 (этапы 2-7): только orderId/customerId/amount
        String value = "{\"eventId\":\"33333333-3333-3333-3333-333333333333\",\"eventType\":\"OrderCreated\",\"eventVersion\":1,"
                + "\"occurredAt\":\"2026-12-05T10:00:00Z\",\"correlationId\":\"corr-8d\","
                + "\"payload\":{\"orderId\":\"77777777-7777-7777-7777-777777777777\",\"customerId\":\"c1\",\"amount\":50.00}}";
        ConsumerRecord<String, String> r = record("OrderCreated", value);

        StringBuilder seen = new StringBuilder();
        pipeline.processVersioned(r, ack, "OrderCreated", OrderCreatedEvent.class,
                null, null,
                e -> seen.append(e.eventVersion()).append(":").append(e.productId()));

        assertThat(seen.toString()).isEqualTo("1:null");
        verify(ack).acknowledge();
    }

    @Test
    void processVersioned_legacyFlatJson_before8d_isProcessed() {
        // плоский формат эпохи 5-8C: без payload, без eventVersion,
        // поля в теле — сообщения «до» 8D остаются читаемыми
        String value = "{\"eventId\":\"44444444-4444-4444-4444-444444444444\",\"eventType\":\"OrderCreated\","
                + "\"orderId\":\"44444444-4444-4444-4444-444444444444\",\"customerId\":\"c1\",\"amount\":70.00,"
                + "\"occurredAt\":\"2026-12-05T09:00:00Z\",\"correlationId\":\"corr-l\"}";
        ConsumerRecord<String, String> r = record("OrderCreated", value);

        StringBuilder seen = new StringBuilder();
        pipeline.processVersioned(r, ack, "OrderCreated", OrderCreatedEvent.class,
                null, null,
                e -> seen.append(e.eventId()).append(":").append(e.orderId()));

        assertThat(seen.toString()).isEqualTo("44444444-4444-4444-4444-444444444444:44444444-4444-4444-4444-444444444444");
        verify(ack).acknowledge();
        verify(kafka, never()).send(any(ProducerRecord.class));
    }

    @Test
    void processVersioned_unknownVersion_rejectedToDlt() {
        // неизвестная версия схемы (v99): consumer её не понимает — REJECT:
        // DLQ (UNSUPPORTED_EVENT_VERSION), handler не запускается, ack после DLT
        String value = envelopeJson("OrderCreated", 99, "{\"orderId\":\"o-x\"}");
        ConsumerRecord<String, String> r = record("OrderCreated", value);
        var handlerCalls = new java.util.concurrent.atomic.AtomicInteger();

        pipeline.processVersioned(r, ack, "OrderCreated", OrderCreatedEvent.class,
                null, null, e -> handlerCalls.incrementAndGet());

        assertThat(handlerCalls.get()).isZero();
        verify(ack).acknowledge(); // после подтверждения записи в DLT
        ProducerRecord<String, String> dl = captureDlt();
        assertThat(dl.topic()).isEqualTo(dlt);
        assertThat(reason(dl).startsWith(DlqReasons.UNSUPPORTED_EVENT_VERSION)).isTrue();
        assertThat(reason(dl)).contains("OrderCreated", "eventVersion=99", "1..4");
        // исходный тип сохранён (для replay)
        assertThat(new String(dl.headers().lastHeader(KafkaConstants.EVENT_TYPE_HEADER).value()))
                .isEqualTo("OrderCreated");
        assertThat(metrics.dlqEvents(dlt)).isEqualTo(1);
    }

    @Test
    void processVersioned_tooOldVersion_rejectedToDlt() {
        // версия ниже oldest (здесь oldest=1, проверим на PaymentCompleted: 0)
        String value = envelopeJson("PaymentCompleted", 0, "{\"paymentId\":\"p1\"}");
        ConsumerRecord<String, String> r = record("PaymentCompleted", value);

        pipeline.processVersioned(r, ack, "PaymentCompleted",
                com.example.mq.common.PaymentCompletedEvent.class,
                null, null, e -> { });

        verify(ack).acknowledge();
        assertThat(reason(captureDlt()).startsWith(DlqReasons.UNSUPPORTED_EVENT_VERSION)).isTrue();
    }

    @Test
    void processVersioned_contractViolation_missingEventId_goesToDlt() {
        // нет обязательного поля eventId в конверте
        String value = "{\"eventType\":\"OrderCreated\",\"eventVersion\":3,"
                + "\"occurredAt\":\"2026-12-05T10:00:00Z\",\"correlationId\":\"corr-8d\","
                + "\"payload\":{\"orderId\":\"o-x\"}}";
        ConsumerRecord<String, String> r = record("OrderCreated", value);
        var handlerCalls = new java.util.concurrent.atomic.AtomicInteger();

        pipeline.processVersioned(r, ack, "OrderCreated", OrderCreatedEvent.class,
                null, null, e -> handlerCalls.incrementAndGet());

        assertThat(handlerCalls.get()).isZero();
        verify(ack).acknowledge();
        String rsn = reason(captureDlt());
        assertThat(rsn.startsWith(DlqReasons.SCHEMA_VIOLATION)).isTrue();
        assertThat(rsn).contains("eventId");
    }

    @Test
    void processVersioned_contractViolation_missingOccurredAt_goesToDlt() {
        // нет обязательного поля occurredAt в конверте
        String value = "{\"eventId\":\"55555555-5555-5555-5555-555555555555\",\"eventType\":\"OrderCreated\",\"eventVersion\":3,"
                + "\"correlationId\":\"corr-8d\",\"payload\":{\"orderId\":\"o-x\"}}";
        ConsumerRecord<String, String> r = record("OrderCreated", value);

        pipeline.processVersioned(r, ack, "OrderCreated", OrderCreatedEvent.class,
                null, null, e -> { });

        verify(ack).acknowledge();
        assertThat(reason(captureDlt()).startsWith(DlqReasons.SCHEMA_VIOLATION)).isTrue();
    }

    @Test
    void processVersioned_contractViolation_typeMismatchWithHeader_goesToDlt() {
        // eventType в теле не совпадает с заголовком x-event-type
        String value = envelopeJson("OrderPaid", 1, "{\"orderId\":\"o-x\"}");
        ConsumerRecord<String, String> r = record("OrderCreated", value);

        pipeline.processVersioned(r, ack, "OrderCreated", OrderCreatedEvent.class,
                null, null, e -> { });

        verify(ack).acknowledge();
        String rsn = reason(captureDlt());
        assertThat(rsn.startsWith(DlqReasons.SCHEMA_VIOLATION)).isTrue();
        assertThat(rsn).contains("mismatch");
    }

    @Test
    void processVersioned_notJson_goesToDltAsInvalidJson() {
        ConsumerRecord<String, String> r = record("OrderCreated", "definitely not json");
        var handlerCalls = new java.util.concurrent.atomic.AtomicInteger();

        pipeline.processVersioned(r, ack, "OrderCreated", OrderCreatedEvent.class,
                null, null, e -> handlerCalls.incrementAndGet());

        assertThat(handlerCalls.get()).isZero();
        verify(ack).acknowledge();
        assertThat(reason(captureDlt()).startsWith(DlqReasons.INVALID_JSON)).isTrue();
    }

    @Test
    void processVersioned_payloadNotAnObject_goesToDltAsInvalidJson() {
        String value = "{\"eventId\":\"55555555-5555-5555-5555-555555555555\",\"eventType\":\"OrderCreated\",\"eventVersion\":3,"
                + "\"occurredAt\":\"2026-12-05T10:00:00Z\",\"payload\":\"just a string\"}";
        ConsumerRecord<String, String> r = record("OrderCreated", value);

        pipeline.processVersioned(r, ack, "OrderCreated", OrderCreatedEvent.class,
                null, null, e -> { });

        verify(ack).acknowledge();
        assertThat(reason(captureDlt()).startsWith(DlqReasons.INVALID_JSON)).isTrue();
    }

    @Test
    void processVersioned_payloadDoesNotMatchSchema_goesToDltAsSchemaViolation() {
        // версия поддерживается (3), но payload не соответствует классу схемы
        // (orderId — строка вместо UUID)
        String value = envelopeJson("OrderCreated", 3, "{\"orderId\":\"not-a-uuid\"}");
        ConsumerRecord<String, String> r = record("OrderCreated", value);
        var handlerCalls = new java.util.concurrent.atomic.AtomicInteger();

        pipeline.processVersioned(r, ack, "OrderCreated", OrderCreatedEvent.class,
                null, null, e -> handlerCalls.incrementAndGet());

        assertThat(handlerCalls.get()).isZero();
        verify(ack).acknowledge();
        assertThat(reason(captureDlt()).startsWith(DlqReasons.SCHEMA_VIOLATION)).isTrue();
    }

    @Test
    void processVersioned_envelopeSchemaAndBusinessChecksStillApply() {
        // после проверки версии работают schema/business-валидаторы
        // (amount <= 0 — бизнес-правило)
        String value = envelopeJson("OrderCreated", 3,
                "{\"orderId\":\"88888888-8888-8888-8888-888888888888\",\"amount\":-5}");
        ConsumerRecord<String, String> r = record("OrderCreated", value);

        pipeline.processVersioned(r, ack, "OrderCreated", OrderCreatedEvent.class,
                e -> EventValidation.first(EventValidation.required("orderId", e.orderId())),
                e -> e.amount() == null || e.amount().signum() > 0 ? null
                        : "field amount must be > 0 (got " + e.amount() + ")",
                e -> { });

        verify(ack).acknowledge();
        assertThat(reason(captureDlt()).startsWith(DlqReasons.BUSINESS_RULE_VIOLATION)).isTrue();
    }

    // ==================== ЭТАП 12: JSON Schema (локальный Schema Registry) ====================

    /**
     * Pipeline с валидацией payload'а по JSON Schema (этап 12) — ровно как
     * в сервисах: KafkaConfig передаёт EventSchemaRegistry.defaultRegistry().
     */
    private KafkaConsumerPipeline pipelineWithSchemaRegistry() {
        return new KafkaConsumerPipeline(kafka, properties, metrics, null, dlt, objectMapper,
                com.example.mq.common.contract.EventSchemaRegistry.defaultRegistry());
    }

    @Test
    void stage12_schemaRegistry_currentVersion_v4_processed() throws Exception {
        // contract test: producer публикует валидное событие ТЕКУЩЕЙ версии
        // (v4: + опциональный discountCode), consumer его читает
        OrderCreatedEvent v4 = OrderCreatedEvent.forOrder(
                UUID.fromString("11111111-1111-1111-1111-111111111111"),
                "customer-1", new java.math.BigDecimal("100.00"),
                "product-1", 1, "web", "SAVE10", "corr-12");
        String value = new EventEnvelopeCodec(objectMapper).encode("OrderCreated", v4);
        ConsumerRecord<String, String> r = record("OrderCreated", value);
        var handlerCalls = new java.util.concurrent.atomic.AtomicInteger();

        pipelineWithSchemaRegistry().processVersioned(r, ack, "OrderCreated",
                OrderCreatedEvent.class, null, null, e -> handlerCalls.incrementAndGet());

        assertThat(handlerCalls.get()).isEqualTo(1);
        verify(ack).acknowledge();
        verify(kafka, never()).send(any(ProducerRecord.class)); // DLT не трогается
        assertThat(metrics.dlqEvents(dlt)).isZero();
    }

    @Test
    void stage12_schemaRegistry_previousVersions_v1_and_v2_processed() {
        // contract test: consumer читает ПРЕДЫДУЩИЕ версии (v1 — эпоха 2-7,
        // v2 — эпоха 8): каждый payload валиден по схеме СВОЙ версии
        String v1 = envelopeJson("OrderCreated", 1,
                "{\"orderId\":\"22222222-2222-2222-2222-222222222222\","
                        + "\"customerId\":\"c-old\",\"amount\":10.0}");
        ConsumerRecord<String, String> r1 = record("OrderCreated", v1);
        var handlerCalls = new java.util.concurrent.atomic.AtomicInteger();
        pipelineWithSchemaRegistry().processVersioned(r1, ack, "OrderCreated",
                OrderCreatedEvent.class, null, null, e -> handlerCalls.incrementAndGet());
        assertThat(handlerCalls.get()).as("v1 обработан").isEqualTo(1);
        verify(ack).acknowledge();

        String v2 = envelopeJson("OrderCreated", 2,
                "{\"orderId\":\"33333333-3333-3333-3333-333333333333\","
                        + "\"customerId\":\"c-old\",\"amount\":20.0,"
                        + "\"productId\":\"product-1\",\"quantity\":2}");
        ConsumerRecord<String, String> r2 = record("OrderCreated", v2);
        pipelineWithSchemaRegistry().processVersioned(r2, ack, "OrderCreated",
                OrderCreatedEvent.class, null, null, e -> handlerCalls.incrementAndGet());
        assertThat(handlerCalls.get()).as("v2 обработан").isEqualTo(2);
        assertThat(metrics.dlqEvents(dlt)).as("в DLT ничего не ушло").isZero();
    }

    @Test
    void stage12_schemaRegistry_incompatibleChange_typeChanged_rejectedToDlt() {
        // consumer ОТКЛОНЯЕТ несовместимое изменение: amount — строка вместо
        // числа (последствие опасной «смены типа поля»). retry бесполезен:
        // сразу DLT (SCHEMA_VIOLATION), handler не запускается, ack после DLT.
        String value = envelopeJson("OrderCreated", 4,
                "{\"orderId\":\"22222222-2222-2222-2222-222222222222\","
                        + "\"customerId\":\"c1\",\"amount\":\"100.00\","
                        + "\"productId\":\"product-1\",\"quantity\":1}");
        ConsumerRecord<String, String> r = record("OrderCreated", value);
        var handlerCalls = new java.util.concurrent.atomic.AtomicInteger();

        pipelineWithSchemaRegistry().processVersioned(r, ack, "OrderCreated",
                OrderCreatedEvent.class, null, null, e -> handlerCalls.incrementAndGet());

        assertThat(handlerCalls.get()).isZero();
        verify(ack).acknowledge(); // после подтверждения записи в DLT
        ProducerRecord<String, String> dl = captureDlt();
        assertThat(dl.topic()).isEqualTo(dlt);
        String rsn = reason(dl);
        assertThat(rsn.startsWith(DlqReasons.SCHEMA_VIOLATION)).isTrue();
        assertThat(rsn).contains("OrderCreated", "v4");
        assertThat(metrics.dlqEvents(dlt)).isEqualTo(1);
    }

    @Test
    void stage12_schemaRegistry_incompatibleChange_missingRequiredField_rejectedToDlt() {
        // consumer отклоняет несовместимое изменение: исчезло обязательное
        // поле productId (field removal) — старый consumer не может работать.
        String value = envelopeJson("OrderCreated", 4,
                "{\"orderId\":\"22222222-2222-2222-2222-222222222222\","
                        + "\"customerId\":\"c1\",\"amount\":10.0}");
        ConsumerRecord<String, String> r = record("OrderCreated", value);
        var handlerCalls = new java.util.concurrent.atomic.AtomicInteger();

        pipelineWithSchemaRegistry().processVersioned(r, ack, "OrderCreated",
                OrderCreatedEvent.class, null, null, e -> handlerCalls.incrementAndGet());

        assertThat(handlerCalls.get()).isZero();
        verify(ack).acknowledge();
        String rsn = reason(captureDlt());
        assertThat(rsn.startsWith(DlqReasons.SCHEMA_VIOLATION)).isTrue();
        assertThat(rsn).contains("productId");
    }

    @Test
    void stage12_schemaRegistry_newEnumValue_BACKORDER_processed() {
        // новое значение enum (v3: + BACKORDER) НЕ ломает consumer: событие
        // валидно по схеме v3, handler получает код как String (генеричная
        // реакция — компенсация не зависит от причины)
        String value = envelopeJson("InventoryFailed", 3,
                "{\"orderId\":\"44444444-4444-4444-4444-444444444444\","
                        + "\"reason\":\"backorder\",\"failureCode\":\"BACKORDER\"}");
        ConsumerRecord<String, String> r = record("InventoryFailed", value);
        AtomicReference<com.example.mq.common.InventoryFailedEvent> seen = new AtomicReference<>();

        pipelineWithSchemaRegistry().processVersioned(r, ack, "InventoryFailed",
                com.example.mq.common.InventoryFailedEvent.class, null, null,
                seen::set);

        assertThat(seen.get()).isNotNull();
        assertThat(seen.get().failureCode()).isEqualTo("BACKORDER");
        verify(ack).acknowledge();
        assertThat(metrics.dlqEvents(dlt)).isZero();
    }

    @Test
    void stage12_schemaRegistry_enumValueOutsideVocabulary_rejectedToDlt() {
        // failureCode вне словаря enum (свободный текст): значение не из
        // контролируемого vocab — несовместимые ДАННЫЕ -> DLT без retry
        String value = envelopeJson("InventoryFailed", 3,
                "{\"orderId\":\"44444444-4444-4444-4444-444444444444\","
                        + "\"reason\":\"custom\",\"failureCode\":\"TYPO_IN_CODE\"}");
        ConsumerRecord<String, String> r = record("InventoryFailed", value);
        var handlerCalls = new java.util.concurrent.atomic.AtomicInteger();

        pipelineWithSchemaRegistry().processVersioned(r, ack, "InventoryFailed",
                com.example.mq.common.InventoryFailedEvent.class, null, null,
                e -> handlerCalls.incrementAndGet());

        assertThat(handlerCalls.get()).isZero();
        verify(ack).acknowledge();
        String rsn = reason(captureDlt());
        assertThat(rsn.startsWith(DlqReasons.SCHEMA_VIOLATION)).isTrue();
        assertThat(rsn).contains("InventoryFailed", "v3", "failureCode");
    }

    @Test
    void stage12_schemaRegistry_legacyExplicitNull_optionalField_processed() {
        // legacy-сериализация (этапы 4-8): явный null в опциональном поле.
        // Нормализация (null == «поля нет») — событие читается, не DLQ.
        String value = envelopeJson("InventoryFailed", 1,
                "{\"orderId\":\"44444444-4444-4444-4444-444444444444\","
                        + "\"reason\":\"out of stock\",\"failureCode\":null}");
        ConsumerRecord<String, String> r = record("InventoryFailed", value);
        AtomicReference<com.example.mq.common.InventoryFailedEvent> seen = new AtomicReference<>();

        pipelineWithSchemaRegistry().processVersioned(r, ack, "InventoryFailed",
                com.example.mq.common.InventoryFailedEvent.class, null, null,
                seen::set);

        assertThat(seen.get()).isNotNull();
        assertThat(seen.get().failureCode()).isNull();
        verify(ack).acknowledge();
        assertThat(metrics.dlqEvents(dlt)).isZero();
    }

    // ==================== Этап 9: correlationId + метрики ====================

    private KafkaConsumerPipeline pipelineWithConsumerMetrics() {
        return new KafkaConsumerPipeline(kafka, properties, metrics,
                new ConsumerMetrics(registry, "test-service"), dlt, objectMapper);
    }

    @Test
    void correlation_kafkaHeader_mdcSetDuringHandler_clearedAfter() {
        // заголовок x-correlation-id — первичный источник: MDC его держит
        // на всё время бизнес-обработки (логи несут [cid:...]), после — очищен
        // (потоки listener'а переиспользуются)
        ConsumerRecord<String, String> r = record("OrderCreated",
                "{\"eventId\":\"e1\",\"orderId\":\"o1\"}");
        r.headers().add(KafkaConstants.CORRELATION_ID_HEADER,
                "cid-42".getBytes(StandardCharsets.UTF_8));
        AtomicReference<String> during = new AtomicReference<>();

        pipelineWithConsumerMetrics().process(r, ack, "OrderCreated",
                json -> objectMapper.readValue(json, Sample.class),
                null, null,
                e -> during.set(MDC.get(CorrelationContext.MDC_KEY)));

        assertThat(during.get()).isEqualTo("cid-42");
        assertThat(MDC.get(CorrelationContext.MDC_KEY)).isNull();
        // метрики: received +1, processed{outcome=success} +1
        assertThat(meterCount("mq.consumer.messages.received", java.util.Map.of())).isEqualTo(1);
        assertThat(meterCount("mq.consumer.processed",
                java.util.Map.of("outcome", "success"))).isEqualTo(1);
    }

    @Test
    void correlation_noHeader_fallbackToEnvelopeJsonField() {
        // старого/внешнего продюсера нет заголовка — fallback на поле
        // correlationId корневого конверта
        String value = "{\"eventId\":\"e1\",\"eventType\":\"OrderCreated\","
                + "\"eventVersion\":1,\"occurredAt\":\"2025-01-01T00:00:00Z\","
                + "\"correlationId\":\"cid-json\",\"payload\":{\"orderId\":\"o1\"}}";
        ConsumerRecord<String, String> r = record("OrderCreated", value);
        AtomicReference<String> during = new AtomicReference<>();

        pipeline.process(r, ack, "OrderCreated",
                json -> objectMapper.readValue(json, Sample.class),
                null, null,
                e -> during.set(MDC.get(CorrelationContext.MDC_KEY)));

        assertThat(during.get()).isEqualTo("cid-json");
        assertThat(MDC.get(CorrelationContext.MDC_KEY)).isNull();
    }

    @Test
    void correlation_errorPath_mdcStillCleared() {
        // даже если обработка упала в DLT, MDC обязан быть очищен в finally
        ConsumerRecord<String, String> r = record("OrderCreated",
                "{\"eventId\":\"e1\",\"orderId\":\"o1\"}");
        r.headers().add(KafkaConstants.CORRELATION_ID_HEADER,
                "cid-err".getBytes(StandardCharsets.UTF_8));

        pipelineWithConsumerMetrics().process(r, ack, "OrderCreated",
                json -> objectMapper.readValue(json, Sample.class),
                null, null,
                e -> { throw new NonRetryableException("boom"); });

        assertThat(MDC.get(CorrelationContext.MDC_KEY)).isNull();
        assertThat(metrics.dlqEvents(dlt)).isEqualTo(1);
        // исход обработки — error (отдельный счётчик processed{outcome=error})
        assertThat(meterCount("mq.consumer.processed",
                java.util.Map.of("outcome", "error"))).isEqualTo(1);
    }

    /** Сумма счётчиков с точным именем и тегами (локальный реестр: все
     *  счётчики mq.consumer.* — от ConsumerMetrics с тегом service). */
    private double meterCount(String name, java.util.Map<String, String> tags) {
        return registry.getMeters().stream()
                .filter(m -> m.getId().getName().equals(name))
                .filter(m -> tags.entrySet().stream()
                        .allMatch(e -> e.getValue().equals(m.getId().getTag(e.getKey()))))
                .filter(m -> m instanceof io.micrometer.core.instrument.Counter)
                .mapToDouble(m -> ((io.micrometer.core.instrument.Counter) m).count())
                .sum();
    }
}

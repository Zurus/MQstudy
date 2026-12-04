package com.example.mq.common.dlq;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.MqProperties;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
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
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.SendResult;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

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
 *       это нужно replay.</li>
 * </ul>
 */
@ExtendWith(MockitoExtension.class)
class KafkaConsumerPipelineTest {

    @Mock
    private KafkaTemplate<String, String> kafka;

    @Mock
    private Acknowledgment ack;

    private final ObjectMapper objectMapper = new ObjectMapper();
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
        pipeline = new KafkaConsumerPipeline(kafka, properties, metrics, dlt);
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
}

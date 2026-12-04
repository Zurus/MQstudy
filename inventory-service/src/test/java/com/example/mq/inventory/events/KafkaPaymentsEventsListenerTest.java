package com.example.mq.inventory.events;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.MqProperties;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.inventory.service.InventoryService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.SendResult;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit-тесты KafkaPaymentsEventsListener (этап 8, saga) — bounded retry + DLT:
 * <ul>
 *   <li>успех → ack, без DLT;</li>
 *   <li>transient → ровно max-retries повторов в памяти, затем DLT —
 *       бесконечного retry нет (конечная точка);</li>
 *   <li>poison (нечитаемый JSON) → сразу DLT, обработка не запускалась;</li>
 *   <li>non-retryable → сразу DLT;</li>
 *   <li>DLT не подтверждена → оригинал НЕ ack'ится (redelivery, no data loss);</li>
 *   <li>чужие события (PaymentRefunded) → log + ack, без обработки.</li>
 * </ul>
 */
@ExtendWith(MockitoExtension.class)
class KafkaPaymentsEventsListenerTest {

    @Mock
    private InventoryService inventoryService;

    @Mock
    private KafkaTemplate<String, String> kafka;

    @Mock
    private Acknowledgment ack;

    private KafkaPaymentsEventsListener listener;

    private final ObjectMapper objectMapper = new ObjectMapper().findAndRegisterModules();
    private final MqProperties properties = new MqProperties();

    private final UUID orderId = UUID.randomUUID();
    private PaymentCompletedEvent paymentCompletedEvent;

    @BeforeEach
    void setUp() {
        // быстрый backoff, мало retry: тесты не ждут реальные секунды
        properties.getRetry().setMaxRetries(2);
        properties.getRetry().setBackoffBase(java.time.Duration.ofMillis(1));
        listener = new KafkaPaymentsEventsListener(inventoryService, kafka,
                objectMapper, properties);
        paymentCompletedEvent = PaymentCompletedEvent.forPayment(
                UUID.randomUUID(), orderId, new BigDecimal("100.00"),
                "product-1", 1, "corr-test");
    }

    private ConsumerRecord<String, String> paymentCompletedRecord(String type, String body) {
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
                KafkaConstants.PAYMENTS_EVENTS_TOPIC, 0, 0L, orderId.toString(), body);
        record.headers().add(KafkaConstants.EVENT_TYPE_HEADER,
                type.getBytes(StandardCharsets.UTF_8));
        return record;
    }

    private String paymentCompletedJson() throws Exception {
        // eventId из события передается в service (этап 8B: техническая дедупликация)
        return objectMapper.writeValueAsString(paymentCompletedEvent);
    }

    private void kafkaSendOk() {
        lenient().when(kafka.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(
                        org.mockito.Mockito.mock(SendResult.class)));
    }

    private ProducerRecord<String, String> captureDltRecord() {
        ArgumentCaptor<ProducerRecord<String, String>> captor =
                ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka).send(captor.capture());
        return captor.getValue();
    }

    // ============================ ТЕСТЫ ============================

    @Test
    void paymentCompleted_success_shouldProcessAndAckWithoutDlt() throws Exception {
        kafkaSendOk();

        listener.onPaymentsEvents(paymentCompletedRecord(
                KafkaConstants.EVENT_PAYMENT_COMPLETED, paymentCompletedJson()), ack);

        verify(inventoryService).processPaymentCompleted(
                paymentCompletedEvent.eventId(), orderId, "product-1", 1, "corr-test");
        verify(ack).acknowledge();
        verify(kafka, never()).send(any(ProducerRecord.class));
    }

    @Test
    void transientError_shouldRetryBoundedTimesThenGoToDlt_noInfiniteLoop() throws Exception {
        kafkaSendOk();
        doThrow(new TransientException("db temporarily unavailable"))
                .when(inventoryService).processPaymentCompleted(any(), any(), any(), any(), any());

        listener.onPaymentsEvents(paymentCompletedRecord(
                KafkaConstants.EVENT_PAYMENT_COMPLETED, paymentCompletedJson()), ack);

        // 1 попытка + max-retries=2 повтора = ровно 3 вызова — цикл ограничен,
        // бесконечного retry нет
        verify(inventoryService, times(3)).processPaymentCompleted(
                any(), any(), any(), any(), any());

        ProducerRecord<String, String> dl = captureDltRecord();
        assertThat(dl.topic()).isEqualTo(KafkaConstants.PAYMENTS_EVENTS_DLT);
        // тот же key (orderId): порядок/аудит по заказу сохраняются
        assertThat(dl.key()).isEqualTo(orderId.toString());
        assertThat(new String(dl.headers().lastHeader(KafkaConstants.DL_REASON_HEADER).value()))
                .startsWith("transient-retries-exhausted");
        // оригинал ack'нут ПОСЛЕ подтверждения DLT — нет ни потери, ни зацикливания
        verify(ack).acknowledge();
    }

    @Test
    void poisonRecord_shouldGoToDltImmediatelyWithoutProcessing() {
        kafkaSendOk();

        listener.onPaymentsEvents(paymentCompletedRecord(
                KafkaConstants.EVENT_PAYMENT_COMPLETED, "{not-json"), ack);

        verify(inventoryService, never())
                .processPaymentCompleted(any(), any(), any(), any(), any());
        ProducerRecord<String, String> dl = captureDltRecord();
        assertThat(dl.topic()).isEqualTo(KafkaConstants.PAYMENTS_EVENTS_DLT);
        assertThat(new String(dl.headers().lastHeader(KafkaConstants.DL_REASON_HEADER).value()))
                .startsWith("poison:");
        verify(ack).acknowledge();
    }

    @Test
    void nonRetryableError_shouldGoToDltImmediately() throws Exception {
        kafkaSendOk();
        doThrow(new NonRetryableException("business rejection"))
                .when(inventoryService).processPaymentCompleted(any(), any(), any(), any(), any());

        listener.onPaymentsEvents(paymentCompletedRecord(
                KafkaConstants.EVENT_PAYMENT_COMPLETED, paymentCompletedJson()), ack);

        // retry бессмысленен: один вызов и сразу DLT
        verify(inventoryService, times(1)).processPaymentCompleted(
                any(), any(), any(), any(), any());
        ProducerRecord<String, String> dl = captureDltRecord();
        assertThat(dl.topic()).isEqualTo(KafkaConstants.PAYMENTS_EVENTS_DLT);
        assertThat(new String(dl.headers().lastHeader(KafkaConstants.DL_REASON_HEADER).value()))
                .startsWith("non-retryable:");
        verify(ack).acknowledge();
    }

    @Test
    void dltPublishFails_originalRecordMustNotBeAcked() throws Exception {
        // DLT недоступна: ack нельзя — брокер доставит оригинал ещё раз (no data loss)
        doAnswer(inv -> CompletableFuture.failedFuture(
                new RuntimeException("kafka down")))
                .when(kafka).send(any(ProducerRecord.class));
        doThrow(new TransientException("db temporarily unavailable"))
                .when(inventoryService).processPaymentCompleted(any(), any(), any(), any(), any());

        listener.onPaymentsEvents(paymentCompletedRecord(
                KafkaConstants.EVENT_PAYMENT_COMPLETED, paymentCompletedJson()), ack);

        verify(inventoryService, times(3)).processPaymentCompleted(
                any(), any(), any(), any(), any());
        verify(ack, never()).acknowledge();
    }

    @Test
    void paymentRefundedEvent_isNotForInventory_shouldAckWithoutProcessing() {
        listener.onPaymentsEvents(paymentCompletedRecord(
                KafkaConstants.EVENT_PAYMENT_REFUNDED, "{\"whatever\":true}"), ack);

        verify(inventoryService, never())
                .processPaymentCompleted(any(), any(), any(), any(), any());
        verify(ack).acknowledge();
        verify(kafka, never()).send(any(ProducerRecord.class));
    }
}

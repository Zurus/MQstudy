package com.example.mq.payment.events;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.PaymentRefundedEvent;
import com.example.mq.common.dlq.DlqMetrics;
import com.example.mq.common.dlq.EventValidation;
import com.example.mq.common.dlq.KafkaConsumerPipeline;
import com.example.mq.payment.domain.Payment;
import com.example.mq.payment.service.PaymentService;
import com.example.mq.payment.simulator.ConsumerFaultSimulator;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * Consumer payment-service (этап 5, расширен в этапах 8/8C): слушает
 * topic {@code orders.events} (consumer group {@code payments-group}).
 *
 * <p>«Полиглотный» топик: тип события — заголовок {@code x-event-type}:
 * <ul>
 *   <li>{@code OrderCreated} — создать платёж, ходить в шлюз, опубликовать
 *       PaymentCompleted (этап 5);</li>
 *   <li>{@code OrderCancelled} — КОМПЕНСИРУЮЩЕЕ действие (этап 8):
 *       платёж COMPLETED -> REFUNDED + опубликовать PaymentRefunded
 *       (до оплаты — «платежа нет», no-op).</li>
 * </ul>
 *
 * <p>Вся механика обработки ошибки — в общем {@link KafkaConsumerPipeline}
 * (common, этап 8C): unknown-type → DLT (UNKNOWN_EVENT_TYPE); чужой, но
 * известный тип → skip+ack; invalid JSON / schema / business rule → DLT;
 * transient → bounded retry → DLT (RETRY_EXHAUSTED); non-retryable → DLT.
 *
 * <p>Manual offset: ack ТОЛЬКО после успешной обработки (платёж/возврат в
 * БД + событие опубликовано И подтверждено Kafka). Crash до ack — redelivery
 * (at-least-once), идемпотентность по eventId гасит дубли (этап 6/8B).
 *
 * <p>Этап 13: учебный сбой {@code AFTER_PUBLISH} (ConsumerFaultSimulator) —
 * краш после бизнес-коммита и публикации PaymentCompleted, до коммита offset.
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaOrdersEventsListener {

    private static final Logger log = LoggerFactory.getLogger(KafkaOrdersEventsListener.class);

    private final PaymentService paymentService;
    private final KafkaPaymentEventPublisher kafkaPaymentEvents;
    private final KafkaConsumerPipeline pipeline;
    private final ObjectMapper objectMapper;
    /** Этап 13: учебные сбои вокруг обработки (AFTER_PUBLISH). */
    private final ConsumerFaultSimulator faultSimulator;

    public KafkaOrdersEventsListener(PaymentService paymentService,
                                     KafkaPaymentEventPublisher kafkaPaymentEvents,
                                     KafkaConsumerPipeline pipeline,
                                     ObjectMapper objectMapper,
                                     ConsumerFaultSimulator faultSimulator) {
        this.paymentService = paymentService;
        this.kafkaPaymentEvents = kafkaPaymentEvents;
        this.pipeline = pipeline;
        this.objectMapper = objectMapper;
        this.faultSimulator = faultSimulator;
    }

    /**
     * Consumer group: по умолчанию {@code payments-group}; в интеграционном
     * тесте конкурентности (этап 8B) второй инстанс запускается с другим
     * group id — две параллельные поставки одной и той же записи.
     */
    public static final String GROUP_ID_PLACEHOLDER =
            "${app.kafka.payments-consumer-group:" + KafkaConstants.PAYMENTS_CONSUMER_GROUP + "}";

    @KafkaListener(topics = KafkaConstants.ORDERS_EVENTS_TOPIC,
            groupId = GROUP_ID_PLACEHOLDER,
            containerFactory = "kafkaListenerContainerFactory")
    public void onOrdersEvents(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String type = header(record, KafkaConstants.EVENT_TYPE_HEADER);
        // Этап 8C: неизвестный тип — НЕ «тихий skip», а DLT
        // (UNKNOWN_EVENT_TYPE) — producer публикует то, что никто не понимает
        if (!KafkaConstants.isKnownEventType(type)) {
            pipeline.unknownEventType(record, ack, type);
            return;
        }
        switch (type) {
            case KafkaConstants.EVENT_ORDER_CREATED -> pipeline.processVersioned(record, ack,
                    "OrderCreated", OrderCreatedEvent.class,
                    // схема: обязательные поля (нечитаемое/неполное тело — poison)
                    e -> EventValidation.first(
                            EventValidation.required("eventId", e.eventId()),
                            EventValidation.required("orderId", e.orderId()),
                            EventValidation.required("amount", e.amount())),
                    // бизнес: количество должно быть положительным
                    e -> EventValidation.positiveIfPresent("quantity", e.quantity()),
                    event -> {
                        Payment completed = paymentService.processOrderCreated(event);
                        if (completed != null) {
                            // этап 8: товар и количество переносим в
                            // PaymentCompleted (inventory-service по ним
                            // зарезервирует товар)
                            kafkaPaymentEvents.publishPaymentCompleted(
                                    PaymentCompletedEvent.forPayment(
                                            completed.getId(), completed.getOrderId(),
                                            completed.getAmount(),
                                            event.productId(), event.quantity(),
                                            event.correlationId()));
                            // Этап 13: учебное окно «после бизнес-коммита
                            // и публикации, до коммита offset»: сбой здесь
                            // = redelivery OrderCreated; маркер eventId
                            // гасит дубль (платёж/маркер/PaymentCompleted —
                            // по одному).
                            faultSimulator.trip(ConsumerFaultSimulator.FaultPoint.AFTER_PUBLISH);
                        }
                        log.info("Processed OrderCreated (offset committed): eventId={}, "
                                + "orderId={}, correlationId={}",
                                event.eventId(), event.orderId(), event.correlationId());
                    });
            case KafkaConstants.EVENT_ORDER_CANCELLED -> pipeline.processVersioned(record, ack,
                    "OrderCancelled", OrderCancelledEvent.class,
                    e -> EventValidation.first(
                            EventValidation.required("eventId", e.eventId()),
                            EventValidation.required("orderId", e.orderId())),
                    null,
                    event -> {
                        Payment refunded = paymentService.handleOrderCancelled(event);
                        if (refunded != null) {
                            kafkaPaymentEvents.publishPaymentRefunded(
                                    PaymentRefundedEvent.forRefund(
                                            refunded.getId(), refunded.getOrderId(),
                                            refunded.getAmount(), event.correlationId()));
                        }
                        log.info("Processed OrderCancelled (offset committed): eventId={}, "
                                        + "orderId={}, refund={} correlationId={}",
                                event.eventId(), event.orderId(),
                                refunded != null ? "published" : "not needed",
                                event.correlationId());
                    });
            // OrderPaid/OrderFailed — события order-service: известны,
            // но payment-service не нужны
            default -> pipeline.skip(record, ack);
        }
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        org.apache.kafka.common.header.Header h = record.headers().lastHeader(name);
        return h == null ? "" : new String(h.value(), StandardCharsets.UTF_8);
    }
}

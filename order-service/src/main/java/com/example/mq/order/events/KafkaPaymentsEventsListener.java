package com.example.mq.order.events;

import com.example.mq.common.KafkaConstants;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.PaymentRefundedEvent;
import com.example.mq.common.dlq.EventValidation;
import com.example.mq.common.dlq.KafkaConsumerPipeline;
import com.example.mq.order.service.OrderService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * Consumer order-service (этап 5, расширен в этапах 8/8C): слушает
 * topic {@code payments.events} (consumer group {@code orders-group}).
 *
 * <p>Тип события — заголовок {@code x-event-type}:
 * <ul>
 *   <li>{@code PaymentCompleted} — CREATED -> PAID (этап 4);</li>
 *   <li>{@code PaymentRefunded} — CANCELLING -> CANCELLED: завершение
 *       компенсации (этап 8).</li>
 * </ul>
 *
 * <p>Вся механика ошибки — в общем {@link KafkaConsumerPipeline} (common,
 * этап 8C): unknown-type / invalid JSON / schema / business rule /
 * retry-exhausted / non-retryable → DLT {@code payments.events.dlt};
 * чужой известный тип → skip+ack. Этап 8D: процессинг через конверт
 * (processVersioned) — версия схемы проверяется по EventContracts.
 *
 * <p>Manual offset: ack только после успешной обработки (маркер eventId +
 * смена статуса + публикация — в одной транзакции, OrderService).
 *
 * <p>Порядок: события одного orderId — в одной партиции (key=orderId):
 * PaymentRefunded не может «опережать» PaymentCompleted того же заказа.
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaPaymentsEventsListener {

    private static final Logger log = LoggerFactory.getLogger(KafkaPaymentsEventsListener.class);

    private final OrderService orderService;
    private final KafkaConsumerPipeline pipeline;
    private final ObjectMapper objectMapper;

    public KafkaPaymentsEventsListener(OrderService orderService,
                                       @Qualifier("paymentsEventsPipeline") KafkaConsumerPipeline pipeline,
                                       ObjectMapper objectMapper) {
        this.orderService = orderService;
        this.pipeline = pipeline;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaConstants.PAYMENTS_EVENTS_TOPIC,
            groupId = KafkaConstants.ORDERS_CONSUMER_GROUP,
            containerFactory = "kafkaListenerContainerFactory")
    public void onPaymentsEvents(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String type = header(record, KafkaConstants.EVENT_TYPE_HEADER);
        if (!KafkaConstants.isKnownEventType(type)) {
            pipeline.unknownEventType(record, ack, type);
            return;
        }
        switch (type) {
            case KafkaConstants.EVENT_PAYMENT_COMPLETED -> pipeline.processVersioned(record, ack,
                    "PaymentCompleted", PaymentCompletedEvent.class,
                    e -> EventValidation.first(
                            EventValidation.required("eventId", e.eventId()),
                            EventValidation.required("orderId", e.orderId()),
                            EventValidation.required("paymentId", e.paymentId()),
                            EventValidation.required("amount", e.amount())),
                    null,
                    event -> {
                        orderService.handlePaymentCompleted(event);
                        log.info("Order marked PAID (offset committed): orderId={}, paymentId={}, "
                                        + "correlationId={}",
                                event.orderId(), event.paymentId(), event.correlationId());
                    });
            case KafkaConstants.EVENT_PAYMENT_REFUNDED -> pipeline.processVersioned(record, ack,
                    "PaymentRefunded", PaymentRefundedEvent.class,
                    e -> EventValidation.first(
                            EventValidation.required("eventId", e.eventId()),
                            EventValidation.required("orderId", e.orderId()),
                            EventValidation.required("paymentId", e.paymentId()),
                            EventValidation.required("amount", e.amount())),
                    null,
                    event -> {
                        orderService.handlePaymentRefunded(event);
                        log.info("PaymentRefunded handled (offset committed): orderId={}, "
                                        + "paymentId={}, correlationId={}",
                                event.orderId(), event.paymentId(), event.correlationId());
                    });
            default -> pipeline.skip(record, ack);
        }
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        org.apache.kafka.common.header.Header h = record.headers().lastHeader(name);
        return h == null ? "" : new String(h.value(), StandardCharsets.UTF_8);
    }
}

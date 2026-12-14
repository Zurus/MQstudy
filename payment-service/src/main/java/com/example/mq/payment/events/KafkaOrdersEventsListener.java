package com.example.mq.payment.events;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * ЗАГЛУШКА (ветка learn, P4): Kafka-listener payment-service вырезан —
 * вернётся в задачах 10–13 (listener orders.events + ручной ack).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/events/KafkaOrdersEventsListener.java</pre>
 *
 * <p>Было в эталоне: @KafkaListener на orders.events (group
 * payments-group — задача 12, key=orderId в одну партицию — задача 11)
 * -> pipeline.process (poison/DLQ/retry — задача 14): OrderCreated ->
 * PaymentService.processOrderCreated -> публикация PaymentCompleted
 * (KafkaPaymentEventPublisher, задача 19, P5); ручной
 * Acknowledgment.acknowledge() ТОЛЬКО после успешной обработки
 * (enable.auto.commit=false + AckMode.MANUAL — задача 13);
 * in-memory bounded retry (app.mq.retry) перед DLT.
 *
 * <p>Метод сохраняет эталонную сигнатуру; @KafkaListener снят, поэтому
 * container на orders.events не поднимается.
 */
@Component
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class KafkaOrdersEventsListener {

    /** orders.events: OrderCreated -> оплата -> PaymentCompleted. */
    public void onOrdersEvents(ConsumerRecord<String, String> record, Acknowledgment ack) {
        throw new UnsupportedOperationException(
                "задача 10: @KafkaListener на orders.events (group payments-group) -> "
                        + "PaymentService.processOrderCreated; ручной ack — задача 13");
    }
}

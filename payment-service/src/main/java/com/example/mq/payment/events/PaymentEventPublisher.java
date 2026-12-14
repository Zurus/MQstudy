package com.example.mq.payment.events;

import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.PaymentRefundedEvent;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * ЗАГЛУШКА (ветка learn, P3): RabbitMQ-публикатор payment-service вырезан —
 * реализуется в задаче 03 (RabbitPaymentFlow).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/events/PaymentEventPublisher.java</pre>
 *
 * <p>Как работало: публикация через {@code ConfirmingPublisher}
 * (publisher confirms, задача 08) в TOPIC exchange orders.exchange
 * (routing key payment.completed -> order-service) + копия в FANOUT
 * orders.fanout для audit-service. Публикация успешна только после
 * подтверждения брокера (иначе EventPublishException — см. задача 08).
 *
 * <p>Только RabbitMQ-транспорт. В Kafka-режиме активен
 * KafkaPaymentEventPublisher (не тронут до P4).
 */
@Component
@ConditionalOnProperty(prefix = "app.rabbitmq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class PaymentEventPublisher {

    public void publishPaymentCompleted(PaymentCompletedEvent event) {
        throw new UnsupportedOperationException(
                "задача 03: опубликовать PaymentCompleted в RabbitMQ (TOPIC exchange + копия в FANOUT для audit)");
    }

    /**
     * Этап 8: PaymentRefunded (компенсация). В RabbitMQ-режиме saga-поток
     * не используется (saga — Kafka-режим); публикуется как копия
     * (topic + fanout -> audit) для полноты контракта событий.
     */
    public void publishPaymentRefunded(PaymentRefundedEvent event) {
        throw new UnsupportedOperationException(
                "задача 20 (saga, Kafka-режим): опубликовать PaymentRefunded (компенсация платежа)");
    }
}

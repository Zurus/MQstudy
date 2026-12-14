package com.example.mq.order.events;

import com.example.mq.common.RabbitConstants;
import com.rabbitmq.client.Channel;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.io.IOException;

/**
 * ЗАГЛУШКА (ветка learn, P3): обработчик PaymentCompleted (Rabbit) вырезан —
 * реализуется в задаче 04 (RabbitOrderFlow).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:order-service/src/main/java/com/example/mq/order/events/PaymentCompletedListener.java</pre>
 *
 * <p>Как работало: ручной ack (ackMode=MANUAL), разбор JSON сами
 * (битое сообщение -> DLQ с понятным логом), retry-очередь
 * payment-completed.retry (TTL/backoff, x-retry-count),
 * идемпотентность по eventId, saga-логика (OrderService),
 * correlationId в MDC (задача 23), метрики ConsumerMetrics (задача 24).
 */
@Component
@ConditionalOnProperty(prefix = "app.rabbitmq", name = "enabled", havingValue = "true", matchIfMissing = true)
public class PaymentCompletedListener {

    @RabbitListener(queues = RabbitConstants.PAYMENT_COMPLETED_QUEUE, id = RabbitConstants.PAYMENT_COMPLETED_QUEUE, ackMode = "MANUAL")
    public void onPaymentCompleted(Message message, Channel channel) throws IOException {
        throw new UnsupportedOperationException(
                "задача 04: обработать PaymentCompleted (Rabbit): ручной ack, retry, идемпотентность по eventId");
    }
}

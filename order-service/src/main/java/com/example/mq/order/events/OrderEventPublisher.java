package com.example.mq.order.events;

import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderConfirmedEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderFailedEvent;
import com.example.mq.common.OrderPaidEvent;

/**
 * Порт публикации событий заказа (этап 5; расширен в этапе 8).
 *
 * <p>OrderService зависит от интерфейса, а не от транспорта. Реализации:
 * <ul>
 *   <li>{@link RabbitOrderEventPublisher} — RabbitMQ (этапы 3-4):
 *       direct (payment) + topic (inventory/notification) + fanout (audit);</li>
 *   <li>{@link KafkaOrderEventPublisher} / OutboxOrderEventPublisher (этап 7) —
 *       Kafka: topic orders.events, key = orderId, тип события — заголовок.</li>
 * </ul>
 * Какая реализация активна — решает конфигурация
 * ({@code app.rabbitmq.enabled} / {@code app.kafka.enabled}):
 * одновременно включаются ровно один транспорт.
 *
 * <p>Этап 8 (saga): добавлен {@link #publishOrderFailed} (заказ FAILED —
 * saga упала до оплаты, компенсация платежа не нужна). OrderCancelled
 * теперь также инициирует компенсацию: payment-service по нему
 * возвращает средства (PaymentRefunded).
 *
 * <p>Этап 8D (версионирование событий): добавлен {@link #publishOrderConfirmed}
 * — ПЕРВЫЙ НОВЫЙ тип события (eventType) с версии 1; существующие
 * consumer'ы не знают его и безопасно игнорируют (UNKNOWN_EVENT_TYPE).
 */
public interface OrderEventPublisher {

    void publishOrderCreated(OrderCreatedEvent event);

    void publishOrderPaid(OrderPaidEvent event);

    /** Этап 8: инициирует компенсацию платежа (payment-service вернёт средства). */
    void publishOrderCancelled(OrderCancelledEvent event);

    /** Этап 8: saga сбилась до оплаты — функциональных потребителей нет. */
    void publishOrderFailed(OrderFailedEvent event);

    /**
     * Этап 8D: новый тип события (OrderConfirmed, v1) — saga happy path
     * завершена (платёж + инвентарь). Старые consumer'ы его не знают
     * и игнорируют — добавление eventType несовместимым не является.
     */
    void publishOrderConfirmed(OrderConfirmedEvent event);
}

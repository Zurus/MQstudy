package com.example.mq.common;

/**
 * Общая топология RabbitMQ проекта (этап 2).
 *
 * Обменник один на два сервиса (упрощение этапа 2; в реальном
 * микросервисном проекте у каждой доменной области обычно свой exchange):
 *
 *   orders.exchange (topic)
 *     ├── order.created     -> payments.order-created   (слушает payment-service)
 *     └── payment.completed -> orders.payment-completed (слушает order-service)
 */
public final class RabbitConstants {

    public static final String EXCHANGE = "orders.exchange";

    public static final String ORDER_CREATED_ROUTING_KEY = "order.created";
    public static final String ORDER_CREATED_QUEUE = "payments.order-created";

    public static final String PAYMENT_COMPLETED_ROUTING_KEY = "payment.completed";
    public static final String PAYMENT_COMPLETED_QUEUE = "orders.payment-completed";

    private RabbitConstants() {
    }
}

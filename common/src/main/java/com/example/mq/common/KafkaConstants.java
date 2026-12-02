package com.example.mq.common;

/**
 * Имена Kafka-объектов (этап 5) — единый источник правды для
 * order-service и payment-service.
 *
 * <p>Схема потока (ключ сообщения — всегда {@code orderId}):
 * <pre>
 *   order-service --OrderCreated(key=orderId)--> topic orders.events
 *       (consumer group: payments-group)
 *   payment-service --PaymentCompleted(key=orderId)--> topic payments.events
 *       (consumer group: orders-group)
 * </pre>
 *
 * <p>Dead-letter topics (DLT): сообщения, которые consumer не смог
 * обработать (retry исчерпаны / non-retryable / poison). Ключ
 * сохраняется, в заголовках — источник и причина (см. DL_*_HEADER).
 */
public final class KafkaConstants {

    /** Доменный поток: OrderCreated (producer — order-service). */
    public static final String ORDERS_EVENTS_TOPIC = "orders.events";

    /** Доменный поток: PaymentCompleted (producer — payment-service). */
    public static final String PAYMENTS_EVENTS_TOPIC = "payments.events";

    /** Dead-letter для orders.events (consumer — payment-service). */
    public static final String ORDERS_EVENTS_DLT = "orders.events.dlt";

    /** Dead-letter для payments.events (consumer — order-service). */
    public static final String PAYMENTS_EVENTS_DLT = "payments.events.dlt";

    /** Consumer group payment-service для orders.events. */
    public static final String PAYMENTS_CONSUMER_GROUP = "payments-group";

    /** Consumer group order-service для payments.events. */
    public static final String ORDERS_CONSUMER_GROUP = "orders-group";

    /** Заголовок DLT: из какого топика пришло мёртвое сообщение. */
    public static final String DL_SOURCE_TOPIC_HEADER = "x-dl-source-topic";

    /** Заголовок DLT: причина, почему сообщение попало в DLT. */
    public static final String DL_REASON_HEADER = "x-dl-reason";

    private KafkaConstants() {
    }
}

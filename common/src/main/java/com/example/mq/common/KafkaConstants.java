package com.example.mq.common;

/**
 * Имена Kafka-объектов (этап 5, расширено в этапе 8) — единый источник
 * правды для order-service, payment-service и inventory-service.
 *
 * <p>Схема потока (ключ сообщения — ВСЕГДА {@code orderId}; тип события —
 * заголовок {@link #EVENT_TYPE_HEADER}):
 * <pre>
 *   order-service --OrderCreated (key=orderId)-->   orders.events
 *       (consumer group: payments-group)
 *   payment-service --PaymentCompleted (key=orderId)--> payments.events
 *       (consumer groups: orders-group, inventory-group)
 *   order-service --OrderCancelled (key=orderId)--> orders.events
 *       (consumer group: payments-group — компенсация, этап 8)
 *   inventory-service --InventoryReserved/InventoryFailed (key=orderId)-->
 *       inventory.events
 *       (consumer group: orders-inventory-group — этап 8)
 *   payment-service --PaymentRefunded (key=orderId)--> payments.events
 *       (consumer group: orders-group — завершение компенсации, этап 8)
 * </pre>
 *
 * <p>Dead-letter topics (DLT): сообщения, которые consumer не смог
 * обработать (retry исчерпаны / non-retryable / poison). Ключ
 * сохраняется, в заголовках — источник и причина (см. DL_*_HEADER).
 * DLT — конечная точка: сообщения туда не возвращаются (нет бесконечного
 * retry, этап 8).
 */
public final class KafkaConstants {

    /** Доменный поток событий заказа (producer — order-service). */
    public static final String ORDERS_EVENTS_TOPIC = "orders.events";

    /** Доменный поток событий платежа (producer — payment-service). */
    public static final String PAYMENTS_EVENTS_TOPIC = "payments.events";

    /** Доменный поток событий инвентаря (producer — inventory-service, этап 8). */
    public static final String INVENTORY_EVENTS_TOPIC = "inventory.events";

    /** Dead-letter для orders.events (consumer — payment-service). */
    public static final String ORDERS_EVENTS_DLT = "orders.events.dlt";

    /** Dead-letter для payments.events (consumer — order-service). */
    public static final String PAYMENTS_EVENTS_DLT = "payments.events.dlt";

    /** Dead-letter для inventory.events (consumer — order-service, этап 8). */
    public static final String INVENTORY_EVENTS_DLT = "inventory.events.dlt";

    /** Consumer group payment-service для orders.events. */
    public static final String PAYMENTS_CONSUMER_GROUP = "payments-group";

    /** Consumer group order-service для payments.events. */
    public static final String ORDERS_CONSUMER_GROUP = "orders-group";

    /** Consumer group inventory-service для payments.events (этап 8). */
    public static final String INVENTORY_CONSUMER_GROUP = "inventory-group";

    /** Consumer group order-service для inventory.events (этап 8). */
    public static final String ORDERS_INVENTORY_CONSUMER_GROUP = "orders-inventory-group";

    /** Consumer group (log-only) order-service для inventory.events.dlt (этап 8). */
    public static final String INVENTORY_DLT_ORDER_GROUP = "orders-inventory-dlt-group";

    /** Consumer group (log-only) inventory-service для payments.events.dlt (этап 8). */
    public static final String PAYMENTS_DLT_INVENTORY_GROUP = "inventory-payments-dlt-group";

    /**
     * Заголовок с типом события (например {@value #EVENT_ORDER_CREATED}).
     * Ставит каждый producer; по нему listener различает события
     * «полиглотного» топика (в одном потоке живут несколько типов).
     * Этап 8: с ним listener'ы dispatch'ат по типу, а не угадывают по телу.
     */
    public static final String EVENT_TYPE_HEADER = "x-event-type";

    /**
     * Этап 9: заголовок со сквозным id сценария (correlationId).
     * Ставит каждый producer (вместе с конвертом, который тоже несёт
     * correlationId); consumer читает заголовок первым, а поле конверта —
     * как fallback для сообщений «до» этапа 9. По нему в логах (MDC)
     * связываются все события одного сценария (см. README «Этап 9»).
     */
    public static final String CORRELATION_ID_HEADER = "x-correlation-id";

    // ---------- типы событий (значения заголовка x-event-type) ----------

    public static final String EVENT_ORDER_CREATED = "OrderCreated";
    public static final String EVENT_ORDER_PAID = "OrderPaid";
    public static final String EVENT_ORDER_CANCELLED = "OrderCancelled";
    /** Этап 8D: НОВЫЙ тип — подтверждение заказа (saga завершена успешно). */
    public static final String EVENT_ORDER_CONFIRMED = "OrderConfirmed";
    public static final String EVENT_ORDER_FAILED = "OrderFailed";
    public static final String EVENT_PAYMENT_COMPLETED = "PaymentCompleted";
    public static final String EVENT_PAYMENT_REFUNDED = "PaymentRefunded";
    public static final String EVENT_INVENTORY_RESERVED = "InventoryReserved";
    public static final String EVENT_INVENTORY_FAILED = "InventoryFailed";

    /** Заголовок DLT: из какого топика пришло мёртвое сообщение. */
    public static final String DL_SOURCE_TOPIC_HEADER = "x-dl-source-topic";

    /** Заголовок DLT: причина, почему сообщение попало в DLT. */
    public static final String DL_REASON_HEADER = "x-dl-reason";

    /**
     * Полный словарь типов событий системы (этап 8C): все типы, которые
     * может поставить любой producer. Consumer различает три случая:
     * <ul>
     *   <li>тип мне известен и нужен -> обработка;</li>
     *   <li>тип известен (есть в словаре), но НЕ для меня (полиглотный
     *       топик) -> skip (ack), это нормально;</li>
     *   <li>тип НЕ в словаре (unknown) -> DLT (UNKNOWN_EVENT_TYPE): кто-то
     *       публикует то, что старые consumer'ы не понимают, — событие
     *       нельзя молча выбрасывать (см. README «Этап 8C»).</li>
     * </ul>
     */
    public static final java.util.Set<String> KNOWN_EVENT_TYPES = java.util.Set.of(
            EVENT_ORDER_CREATED, EVENT_ORDER_PAID, EVENT_ORDER_CANCELLED,
            EVENT_ORDER_CONFIRMED, EVENT_ORDER_FAILED, EVENT_PAYMENT_COMPLETED,
            EVENT_PAYMENT_REFUNDED, EVENT_INVENTORY_RESERVED, EVENT_INVENTORY_FAILED);

    /** Этап 8C/8D: true, если тип есть в общем словаре событий.
     *  (8D: +OrderConfirmed — новые consumer'ы тип знают; запущенные ДО 8D
     *   нет — у них запись пойдёт в DLT как UNKNOWN_EVENT_TYPE.) */
    public static boolean isKnownEventType(String type) {
        return type != null && !type.isBlank() && KNOWN_EVENT_TYPES.contains(type);
    }

    private KafkaConstants() {
    }
}

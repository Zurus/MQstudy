package com.example.mq.common;

/**
 * Общая топология RabbitMQ проекта (этапы 3-4: retry + DLQ + маршрутизация).
 *
 * <p>Этап 4: ВТРИ типа exchange'ей, каждый делает свою работу:
 *
 * <pre>
 * orders.direct (DIRECT) — точное совпадение binding key:
 *   └── [order.created]        -> payments.order-created
 *
 * orders.exchange (TOPIC) — доменный «автобус» событий, паттерны по точкам:
 *   ├── [order.created]        -> inventory.order-created
 *   ├── [order.created]        -> notifications.order-events   (1 из 2 bindings)
 *   ├── [order.paid]           -> notifications.order-events   (2 из 2 bindings)
 *   ├── [payment.completed]    -> orders.payment-completed
 *   ├── [order.created.retry]  -> payments.order-created.retry (TTL -> обратно, DLX: orders.direct)
 *   ├── [payment.completed.retry] -> orders.payment-completed.retry (TTL -> обратно, DLX: orders.exchange)
 *   └── order.cancelled / inventory.* — копий в functional-очереди нет
 *       (на topic-exchange они «недороутятся», но audit получает их через fanout)
 *
 * orders.fanout (FANOUT) — «копия всем», routing key игнорируется:
 *   └── (любой)                -> audit.events
 *
 * orders.exchange.dlx (TOPIC) — dead-letter (этап 3):
 *   ├── [order.created.dlq]    -> orders.dlq
 *   └── [payment.completed.dlq]-> orders.dlq
 * </pre>
 *
 * <p>Retry/DLQ (этап 3): при transient-ошибке consumer публикует копию в
 * retry-очередь с per-message TTL (exponential backoff); TTL истёк — брокер
 * dead-letter'ит её обратно (DLX retry-очереди) в основную очередь.
 * Счётчик попыток — заголовок x-retry-count; исчерпанные/non-retryable — в DLQ.
 *
 * <p>Топология объявляется ОБЩИМ классом {@link com.example.mq.common.rabbit.RabbitTopology}
 * (импортится каждым сервисом) — идентичные объявления не конфликтуют, и
 * очереди существуют, даже если «чужой» сервис не запущен.
 */
public final class RabbitConstants {

    private RabbitConstants() {
    }

    // ---------- exchange'и (3 типа + DLX) ----------

    /** Topic-exchange: доменный «автобус» событий (паттерны по точкам). */
    public static final String EXCHANGE = "orders.exchange";

    /** Direct exchange: точное совпадение binding key (платежи). */
    public static final String EXCHANGE_DIRECT = "orders.direct";

    /** Fanout exchange: копия КАЖДОГО события всем связанным очередям (audit). */
    public static final String EXCHANGE_FANOUT = "orders.fanout";

    /** Dead-letter exchange (этап 3): сюда идут «умершие» сообщения основных очередей. */
    public static final String DLX = "orders.exchange.dlx";

    // ---------- события заказов (routing keys) ----------

    public static final String ORDER_CREATED_ROUTING_KEY = "order.created";
    public static final String ORDER_PAID_ROUTING_KEY = "order.paid";
    public static final String ORDER_CANCELLED_ROUTING_KEY = "order.cancelled";

    /** Этап 8: saga-сбой заказа до оплаты (функциональных потребителей нет). */
    public static final String ORDER_FAILED_ROUTING_KEY = "order.failed";

    /** Этап 8D: подтверждение заказа (saga happy path, новый тип события). */
    public static final String ORDER_CONFIRMED_ROUTING_KEY = "order.confirmed";

    public static final String PAYMENT_COMPLETED_ROUTING_KEY = "payment.completed";

    /** Этап 8: возврат средств (компенсация; функциональных потребителей нет). */
    public static final String PAYMENT_REFUNDED_ROUTING_KEY = "payment.refunded";

    // ---------- события инвентаря (routing keys) ----------

    public static final String INVENTORY_RESERVED_ROUTING_KEY = "inventory.reserved";
    public static final String INVENTORY_FAILED_ROUTING_KEY = "inventory.failed";

    // ---------- очереди: основной поток ----------

    /** payment-service: только order.created (через DIRECT exchange). */
    public static final String ORDER_CREATED_QUEUE = "payments.order-created";

    /** order-service: payment.completed. */
    public static final String PAYMENT_COMPLETED_QUEUE = "orders.payment-completed";

    /** inventory-service: только order.created (через TOPIC exchange). */
    public static final String INVENTORY_QUEUE = "inventory.order-created";

    /** notification-service: order.created И order.paid (два binding'а на TOPIC). */
    public static final String NOTIFICATIONS_QUEUE = "notifications.order-events";

    /** audit-service: копия всех событий (FANOUT). */
    public static final String AUDIT_QUEUE = "audit.events";

    // ---------- retry-очереди (TTL -> обратно в функциональный exchange) ----------

    public static final String ORDER_CREATED_RETRY_ROUTING_KEY = "order.created.retry";
    public static final String ORDER_CREATED_RETRY_QUEUE = "payments.order-created.retry";

    public static final String PAYMENT_COMPLETED_RETRY_ROUTING_KEY = "payment.completed.retry";
    public static final String PAYMENT_COMPLETED_RETRY_QUEUE = "orders.payment-completed.retry";

    // ---------- dead-letter (этап 3) ----------

    public static final String DLQ = "orders.dlq";

    public static final String ORDER_CREATED_DLQ_ROUTING_KEY = "order.created.dlq";
    public static final String PAYMENT_COMPLETED_DLQ_ROUTING_KEY = "payment.completed.dlq";

    // ---------- заголовки ----------

    /** Счётчик повторных попыток (int). Ставится retry-публикацией. */
    public static final String RETRY_COUNT_HEADER = "x-retry-count";

    /**
     * Этап 9: AMQP-заголовок со сквозным id сценария (correlationId).
     * Ставит ConfirmingPublisher для событий, у которых есть correlationId;
     * consumer читает заголовок первым, поле JSON — как fallback.
     */
    public static final String CORRELATION_ID_HEADER = "correlationId";

    /**
     * Заголовок Jackson2JsonMessageConverter с полным именем класса события
     * (используется для распознания типа в «полиглотных» очередях,
     * например notifications.order-events получает два разных события).
     */
    public static final String TYPE_ID_HEADER = "__TypeId__";
}

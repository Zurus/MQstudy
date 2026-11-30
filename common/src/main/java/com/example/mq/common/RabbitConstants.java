package com.example.mq.common;

/**
 * Общая топология RabbitMQ проекта (этап 3: retry + DLQ).
 *
 * <pre>
 * orders.exchange (topic)                                  orders.exchange.dlx (topic)
 *   ├── order.created        -> payments.order-created      ├── order.created.dlq     ┐
 *   ├── payment.completed    -> orders.payment-completed    └── payment.completed.dlq ├──> orders.dlq
 *   ├── order.created.retry  -> payments.order-created.retry (TTL -> обратно в orders.exchange)
 *   └── payment.completed.retry -> orders.payment-completed.retry (TTL -> обратно в orders.exchange)
 * </pre>
 *
 * Retry: при transient-ошибке consumer НЕ requeue'ит сообщение обратно в
 * основную очередь (был бы «горячий» цикл), а публикует его копию в
 * retry-очередь с per-message TTL (exponential backoff). TTL истёк —
 * брокер сам «выдавит» сообщение (dead letter) обратно в основную очередь
 * через orders.exchange. Счётчик попыток — заголовок x-retry-count.
 *
 * DLQ: main-очереди имеют x-dead-letter-exchange = orders.exchange.dlx.
 * Сообщение, отклонённое с requeue=false (non-retryable ошибка или
 * исчерпанные retry), попадает в orders.dlq, откуда его читает
 * DeadLetterListener (логирует).
 *
 * Упрощение этапов 2-3: ОБА сервиса объявляют всю топологию целиком —
 * идентичные объявления не конфликтуют, и очереди существуют, даже если
 * «чужой» сервис не запущен.
 */
public final class RabbitConstants {

    private RabbitConstants() {
    }

    // ---------- exchange'и ----------

    /** Основной topic-exchange проекта. */
    public static final String EXCHANGE = "orders.exchange";

    /** Dead-letter exchange: сюда идут «умершие» сообщения основных очередей. */
    public static final String DLX = "orders.exchange.dlx";

    // ---------- основной поток ----------

    public static final String ORDER_CREATED_ROUTING_KEY = "order.created";
    public static final String ORDER_CREATED_QUEUE = "payments.order-created";

    public static final String PAYMENT_COMPLETED_ROUTING_KEY = "payment.completed";
    public static final String PAYMENT_COMPLETED_QUEUE = "orders.payment-completed";

    // ---------- retry-очереди (TTL -> обратно в EXCHANGE) ----------

    public static final String ORDER_CREATED_RETRY_ROUTING_KEY = "order.created.retry";
    public static final String ORDER_CREATED_RETRY_QUEUE = "payments.order-created.retry";

    public static final String PAYMENT_COMPLETED_RETRY_ROUTING_KEY = "payment.completed.retry";
    public static final String PAYMENT_COMPLETED_RETRY_QUEUE = "orders.payment-completed.retry";

    // ---------- dead-letter ----------

    public static final String DLQ = "orders.dlq";

    public static final String ORDER_CREATED_DLQ_ROUTING_KEY = "order.created.dlq";
    public static final String PAYMENT_COMPLETED_DLQ_ROUTING_KEY = "payment.completed.dlq";

    // ---------- заголовки ----------

    /** Счётчик повторных попыток (int). Ставится retry-публикацией. */
    public static final String RETRY_COUNT_HEADER = "x-retry-count";
}

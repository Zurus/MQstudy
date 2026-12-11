package com.example.mq.securitylab.lab;

/**
 * Этап 15: общие константы безопасных кластеров (принципалы, пароли,
 * топология, порты).
 *
 * <p>Один источник правды для ТРЕХ сред:
 * <ul>
 *   <li>IT-тесты (Testcontainers-кластеры {@code SecureKafkaCluster} /
 *       {@code SecureRabbitCluster});</li>
 *   <li>standalone-демо против compose-профиля {@code security}
 *       (KafkaSecurityDemo / RabbitSecurityDemo / RabbitQuorumDemo);</li>
 *   <li>compose-инфраструктура (infra/security/**, docker-compose.yml).</li>
 * </ul>
 *
 * <p>Принцип: ПО ОДНОМУ принципу/пользователю НА РОЛЬ и минимальные
 * права. {@code intruder} — валидный пользователь без единого ACL:
 * демонстрирует, что аутентификация ≠ авторизация.
 */
public final class SecurityConstants {

    private SecurityConstants() {
    }

    // ============================ Kafka: принципалы ============================

    /** Супер-пользователь (admin, управление кластером). */
    public static final String ADMIN_USER = "admin";
    public static final String ADMIN_PASSWORD = "admin-pass";
    /** Межброкерный принципал (SASL на INTERNAL-listener'е). */
    public static final String INTERNAL_USER = "kafka-internal";
    public static final String INTERNAL_PASSWORD = "kafka-internal-pass";
    /** Producer заказов: только Write+Describe на orders.events. */
    public static final String ORDERS_PRODUCER = "orders-producer";
    public static final String ORDERS_PRODUCER_PASSWORD = "orders-producer-pass";
    /** Consumer заказов: только Read+Describe на orders.events + своя группа. */
    public static final String ORDERS_CONSUMER = "orders-consumer";
    public static final String ORDERS_CONSUMER_PASSWORD = "orders-consumer-pass";
    /** Consumer платежей: только Read+Describe на payments.events + своя группа. */
    public static final String PAYMENTS_CONSUMER = "payments-consumer";
    public static final String PAYMENTS_CONSUMER_PASSWORD = "payments-consumer-pass";
    /** Валидные credentials, НО ноль ACL — любой доступ отклоняется. */
    public static final String INTRUDER = "intruder";
    public static final String INTRUDER_PASSWORD = "intruder-pass";

    /** Фиксированные порты хоста EXTERNAL-listener'а: 19091/19092/19093. */
    public static final int KAFKA_EXTERNAL_PORT_BASE = 19090;

    /** Топик для отказоустойчивых проверок (RF=3, min.insync.replicas=2). */
    public static final String SURVIVAL_TOPIC = "survival.events";
    public static final String SURVIVAL_GROUP = "survival-consumer-group";

    // ======================== RabbitMQ: пользователи ========================

    /** Служебный admin для управления (Management API / rabbitmqctl). */
    public static final String RABBIT_ADMIN_USER = "bootstrap-admin";
    public static final String RABBIT_ADMIN_PASSWORD = "bootstrap-pass";
    public static final String ORDER_PRODUCER = "order-producer";
    public static final String ORDER_PRODUCER_PASSWORD = "order-producer-pass";
    public static final String ORDER_CONSUMER = "order-consumer";
    public static final String ORDER_CONSUMER_PASSWORD = "order-consumer-pass";
    public static final String PAYMENT_CONSUMER = "payment-consumer";
    public static final String PAYMENT_CONSUMER_PASSWORD = "payment-consumer-pass";
    /** Валидный пользователь БЕЗ прав (демонстрация «доступа с запретом»). */
    public static final String RABBIT_INTRUDER = "intruder";
    public static final String RABBIT_INTRUDER_PASSWORD = "intruder-pass";

    // ========================= RabbitMQ: топология =========================

    public static final String VHOST_ORDERS = "orders";
    public static final String VHOST_PAYMENTS = "payments";
    public static final String ORDERS_EXCHANGE = "orders.exchange";
    public static final String ORDERS_QUEUE = "orders.events.q";
    public static final String ORDERS_ROUTING_KEY = "order.created";
    public static final String PAYMENTS_EXCHANGE = "payments.exchange";
    public static final String PAYMENTS_QUEUE = "payments.events.q";
    public static final String PAYMENTS_ROUTING_KEY = "payment.completed";

    // ========================== RabbitMQ: порты ==========================

    /** Наружные порты compose-профиля security (rmq-1). */
    public static final int RABBIT_AMQPS_PORT = 15671;
    public static final int RABBIT_MGMT_PORT = 15672;
}

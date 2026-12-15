package com.example.mq.tasks.test;

import org.testcontainers.containers.RabbitMQContainer;

/**
 * Общий RabbitMQ (с management-плагином) для интеграционных тестов
 * заданий (Testcontainers).
 *
 * <p>Образ совпадает с main (reference/v1.0):
 * {@code rabbitmq:3.13-management-alpine}.
 *
 * <p>Использование:
 * <pre>
 * try (TestRabbitBroker rabbit = TestRabbitBroker.start()) {
 *     apps.start(OrderApplication.class,
 *             "--app.rabbitmq.enabled=true",
 *             "--app.rabbitmq.uri=" + rabbit.amqpUrl(),
 *             "--spring.rabbitmq.host=" + rabbit.host(),
 *             "--spring.rabbitmq.port=" + rabbit.amqpPort(), ...);
 * }
 * </pre>
 */
public final class TestRabbitBroker implements AutoCloseable {

    /** Образ, как в main (reference/v1.0). */
    public static final String IMAGE = "rabbitmq:3.13-management-alpine";

    private final RabbitMQContainer container;

    private TestRabbitBroker(RabbitMQContainer container) {
        this.container = container;
    }

    /** Поднять брокер с management-плагином. */
    public static TestRabbitBroker start() {
        RabbitMQContainer c = new RabbitMQContainer(IMAGE);
        c.start();
        return new TestRabbitBroker(c);
    }

    /** AMQP URL (amqp://user:pass@host:port) для клиентов. */
    public String amqpUrl() {
        return container.getAmqpUrl();
    }

    public String host() {
        return container.getHost();
    }

    /** Mapped-порт 5672. */
    public int amqpPort() {
        return container.getAmqpPort();
    }

    /** Мapped-порт management API (15672). */
    public int managementPort() {
        return container.getMappedPort(15672);
    }

    /** Management API (http://host:15672/mgmt) — rabbitmqctl-проверки. */
    public String managementUrl() {
        return container.getHttpUrl();
    }

    /** Учётные данные management/AMQP (по умолчанию admin/admin). */
    public String username() {
        return container.getAdminUsername();
    }

    public String password() {
        return container.getAdminPassword();
    }

    /** Доступ к контейнеру (расширенные настройки). */
    public RabbitMQContainer container() {
        return container;
    }

    @Override
    public void close() {
        if (container.isRunning()) {
            container.stop();
        }
    }
}

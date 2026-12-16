package com.example.mq.tasks.test;

import org.springframework.test.context.DynamicPropertyRegistry;

import java.util.ArrayList;
import java.util.List;

/**
 * Свойства тестовых Spring-контекстов (Testcontainers-контейнеры) —
 * общие для тестов заданий.
 *
 * <p>Два формата передачи:
 * <ul>
 *   <li>{@link #db}/{@link #rabbit} — для {@code @DynamicPropertySource}
 *       (@SpringBootTest-контекст в классе теста);</li>
 *   <li>{@link #dbArgs}/{@link #rabbitArgs}/{@link #dbAndRabbitArgs} —
 *       аргументы {@code --spring....} для {@link ServiceApps#start}
 *       (живые контексты сервисов).</li>
 * </ul>
 */
public final class TestProps {

    private TestProps() {
    }

    /** {@code @DynamicPropertySource}: подключение к Testcontainers-RabbitMQ. */
    public static void rabbit(DynamicPropertyRegistry registry, TestRabbitBroker broker) {
        registry.add("spring.rabbitmq.host", broker::host);
        registry.add("spring.rabbitmq.port", broker::amqpPort);
        registry.add("spring.rabbitmq.username", broker::username);
        registry.add("spring.rabbitmq.password", broker::password);
    }

    /** {@code @DynamicPropertySource}: подключение к Testcontainers-Postgres. */
    public static void db(DynamicPropertyRegistry registry, TestPostgres pg, String database) {
        registry.add("spring.datasource.url", () -> pg.jdbcUrlFor(database));
        registry.add("spring.datasource.username", pg::username);
        registry.add("spring.datasource.password", pg::password);
    }

    /** Аргументы {@link ServiceApps#start}: Postgres-база (+ доп. свойства). */
    public static String[] dbArgs(TestPostgres pg, String database, String... extra) {
        List<String> args = new ArrayList<>(List.of(
                "--spring.datasource.url=" + pg.jdbcUrlFor(database),
                "--spring.datasource.username=" + pg.username(),
                "--spring.datasource.password=" + pg.password()));
        args.addAll(List.of(extra));
        return args.toArray(new String[0]);
    }

    /** Аргументы {@link ServiceApps#start}: RabbitMQ-брокер (+ доп. свойства). */
    public static String[] rabbitArgs(TestRabbitBroker broker, String... extra) {
        List<String> args = new ArrayList<>(List.of(
                "--spring.rabbitmq.host=" + broker.host(),
                "--spring.rabbitmq.port=" + broker.amqpPort(),
                "--spring.rabbitmq.username=" + broker.username(),
                "--spring.rabbitmq.password=" + broker.password()));
        args.addAll(List.of(extra));
        return args.toArray(new String[0]);
    }

    /** Аргументы {@link ServiceApps#start}: база + брокер (+ доп. свойства). */
    public static String[] dbAndRabbitArgs(TestPostgres pg, String database,
                                           TestRabbitBroker broker, String... extra) {
        List<String> args = new ArrayList<>(List.of(dbArgs(pg, database)));
        args.addAll(List.of(rabbitArgs(broker)));
        args.addAll(List.of(extra));
        return args.toArray(new String[0]);
    }

    /** {@code @DynamicPropertySource}: Testcontainers-Kafka + Kafka-режим. */
    public static void kafka(DynamicPropertyRegistry registry, TestKafkaBroker broker) {
        registry.add("app.kafka.enabled", () -> "true");
        registry.add("app.rabbitmq.enabled", () -> "false");
        registry.add("spring.kafka.bootstrap-servers", broker::bootstrapServers);
    }

    /** Аргументы {@link ServiceApps#start}: Kafka-брокер + Kafka-режим (+ доп. свойства). */
    public static String[] kafkaArgs(TestKafkaBroker broker, String... extra) {
        List<String> args = new ArrayList<>(List.of(
                "--app.kafka.enabled=true",
                "--app.rabbitmq.enabled=false",
                "--spring.kafka.bootstrap-servers=" + broker.bootstrapServers()));
        args.addAll(List.of(extra));
        return args.toArray(new String[0]);
    }

    /** Аргументы {@link ServiceApps#start}: база + Kafka-брокер (+ доп. свойства). */
    public static String[] dbAndKafkaArgs(TestPostgres pg, String database,
                                          TestKafkaBroker broker, String... extra) {
        List<String> args = new ArrayList<>(List.of(dbArgs(pg, database)));
        args.addAll(List.of(kafkaArgs(broker)));
        args.addAll(List.of(extra));
        return args.toArray(new String[0]);
    }
}

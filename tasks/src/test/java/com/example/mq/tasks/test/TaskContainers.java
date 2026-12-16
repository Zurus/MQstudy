package com.example.mq.tasks.test;

/**
 * Общие Testcontainers-контейнеры тестов заданий (ленивый старт).
 *
 * <p>Ленивость важна: классы будущих задач (@Disabled) ЗАГРУЖАЮТСЯ при
 * обнаружении тестов, но контейнеры им НЕ нужны — старт только при
 * первом обращении ({@code @DynamicPropertySource} / {@code @BeforeAll}
 * активного класса). Остановка — в {@code @AfterAll} класса
 * ({@link #close()}).
 *
 * <p>Без Docker тесты классов не исполняются
 * ({@code @EnabledIf DockerCondition#isDockerAvailable}), контейнеры
 * так и не стартуют — ничего не «течёт».
 *
 * <p>Один PG-контейнер на класс теста; баз разные (orderdb / paymentdb /
 * ...): либо одна БД, либо инициализационный скрипт
 * {@code test-postgres-init.sql} (создаёт paymentdb/inventorydb/auditdb).
 */
public final class TaskContainers {

    private static TestPostgres PG;
    private static TestRabbitBroker RABBIT;
    private static TestKafkaBroker KAFKA;

    private TaskContainers() {
    }

    /** Общий PostgreSQL с базой {@code databaseName} (первый вызов — старт контейнера). */
    public static synchronized TestPostgres pg(String databaseName) {
        if (PG == null) {
            PG = TestPostgres.start(databaseName);
        }
        return PG;
    }

    /** То же, но с init-скриптом (создание доп. баз для E2E). */
    public static synchronized TestPostgres pg(String databaseName, String initScript) {
        if (PG == null) {
            PG = TestPostgres.start(databaseName, initScript);
        }
        return PG;
    }

    /** Общий RabbitMQ (management-плагин). */
    public static synchronized TestRabbitBroker rabbit() {
        if (RABBIT == null) {
            RABBIT = TestRabbitBroker.start();
        }
        return RABBIT;
    }

    /** Общий Kafka (KRaft, одиночный брокер). */
    public static synchronized TestKafkaBroker kafka() {
        if (KAFKA == null) {
            KAFKA = TestKafkaBroker.start();
        }
        return KAFKA;
    }

    /** Остановить контейнеры (вызвать в {@code @AfterAll} класса теста). */
    public static synchronized void close() {
        if (RABBIT != null) {
            RABBIT.close();
            RABBIT = null;
        }
        if (PG != null) {
            PG.close();
            PG = null;
        }
        if (KAFKA != null) {
            KAFKA.close();
            KAFKA = null;
        }
    }
}

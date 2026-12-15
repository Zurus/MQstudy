package com.example.mq.tasks.test;

import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Общий PostgreSQL для интеграционных тестов заданий (Testcontainers).
 *
 * <p>Один экземпляр = одна база. Разным сервисам — разные базы
 * (orderdb / paymentdb / inventorydb ...): либо отдельные контейнеры
 * (каждому сервису свой — как в main), либо один контейнер +
 * доп. БД, созданные JDBC'ом. Паттерн — FinalIncidentIntegrationTest
 * в main (тег reference/v1.0):
 *
 * <pre>
 * PostgreSQLContainer&lt;?&gt; PG =
 *         new PostgreSQLContainer&lt;&gt;("postgres:16-alpine").withDatabaseName("paymentdb");
 * ...
 * "--spring.datasource.url=" + PG.getJdbcUrl().replace("/postgres", "/paymentdb")
 * </pre>
 *
 * <p>Использование:
 * <pre>
 * try (TestPostgres pg = TestPostgres.start("paymentdb")) {
 *     apps.start(PaymentApplication.class,
 *             "--spring.datasource.url=" + pg.jdbcUrl(),
 *             "--spring.datasource.username=" + pg.username(),
 *             "--spring.datasource.password=" + pg.password());
 * }
 * </pre>
 */
public final class TestPostgres implements AutoCloseable {

    /** Образ, как в main (reference/v1.0). */
    public static final String IMAGE = "postgres:16-alpine";

    private final PostgreSQLContainer<?> container;
    private final String databaseName;

    private TestPostgres(PostgreSQLContainer<?> container, String databaseName) {
        this.container = container;
        this.databaseName = databaseName;
    }

    /** Поднять контейнер с базой {@code databaseName}. */
    public static TestPostgres start(String databaseName) {
        PostgreSQLContainer<?> c =
                new PostgreSQLContainer<>(IMAGE).withDatabaseName(databaseName);
        c.start();
        return new TestPostgres(c, databaseName);
    }

    /** Поднять контейнер с базой по умолчанию ({@code appdb}). */
    public static TestPostgres start() {
        return start("appdb");
    }

    /**
     * Поднять контейнер с базой {@code databaseName} и init-скриптом
     * (classpath-ресурс: доп. БД для E2E, {@code test-postgres-init.sql}).
     */
    public static TestPostgres start(String databaseName, String initScript) {
        PostgreSQLContainer<?> c =
                new PostgreSQLContainer<>(IMAGE)
                        .withDatabaseName(databaseName)
                        .withInitScript(initScript);
        c.start();
        return new TestPostgres(c, databaseName);
    }

    /** JDBC URL созданной базы. */
    public String jdbcUrl() {
        return container.getJdbcUrl();
    }

    /**
     * JDBC URL ДРУГОЙ базы на этом же контейнере
     * (база должна быть создана — например, JDBC'ом).
     */
    public String jdbcUrlFor(String otherDatabaseName) {
        return container.getJdbcUrl().replace("/" + databaseName, "/" + otherDatabaseName);
    }

    public String databaseName() {
        return databaseName;
    }

    public String username() {
        return container.getUsername();
    }

    public String password() {
        return container.getPassword();
    }

    /** Хост (для JDBC из других контейнеров). */
    public String host() {
        return container.getHost();
    }

    /** Мapped-порт 5432 (для JDBC из других контейнеров). */
    public int mappedPort() {
        return container.getMappedPort(5432);
    }

    /** Доступ к контейнеру (расширенные настройки). */
    public PostgreSQLContainer<?> container() {
        return container;
    }

    @Override
    public void close() {
        if (container.isRunning()) {
            container.stop();
        }
    }
}

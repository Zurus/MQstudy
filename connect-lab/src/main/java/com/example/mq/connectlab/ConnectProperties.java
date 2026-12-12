package com.example.mq.connectlab;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * app.connect.* — координаты живого кластера для standalone-запуска
 * (compose-профиль connect). IT (Testcontainers) строит те же координаты
 * сам, из контейнеров.
 */
@ConfigurationProperties(prefix = "app.connect")
public record ConnectProperties(
        String scenario,
        String steps,
        Kafka kafka,
        Connect connect,
        Postgres postgres,
        File file) {

    /** connect — единственный сценарий лаборатории; steps — подмножество шагов ("" = все). */
    public record Kafka(String bootstrap) {
    }

    public record Connect(String url) {
    }

    /**
     * jdbc-url — для лабораторий (с хоста);
     * connector-jdbc-url — для CONF'а sink-коннектора (видит его worker в контейнере).
     */
    public record Postgres(String jdbcUrl, String connectorJdbcUrl, String user, String password) {
    }

    /** Каталог на хосте, примонтированный в worker (там file-source читает записи). */
    public record File(String dir) {
    }
}

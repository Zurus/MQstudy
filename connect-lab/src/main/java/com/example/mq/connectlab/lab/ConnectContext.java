package com.example.mq.connectlab.lab;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.nio.file.Path;

/**
 * Координаты живого кластера для сценариев. Одинаково для standalone
 * (compose-профиль connect) и IT (Testcontainers): сценарий знает только
 * ЭТО, а не откуда кластер.
 *
 * @param clientBootstrap    Kafka, куда подключается САМА лаборатория (host-адрес)
 * @param connectBaseUrl     REST API Connect worker'а (http://host:8083)
 * @param clientJdbcUrl      JDBC для лабораторий: прямые запросы к sink-таблицам
 * @param connectorJdbcUrl   JDBC для CONF'а sink-коннектора (видит его worker в контейнере)
 * @param jdbcUser           пользователь Postgres
 * @param jdbcPassword       пароль Postgres
 * @param fileDir            каталог НА ХОСТЕ, примонтированный в worker
 *                           (ConnectConstants.CONNECT_DATA_DIR) — туда file-source
 *                           коннектор читает записи
 * @param json               ObjectMapper
 */
public record ConnectContext(
        String clientBootstrap,
        String connectBaseUrl,
        String clientJdbcUrl,
        String connectorJdbcUrl,
        String jdbcUser,
        String jdbcPassword,
        Path fileDir,
        ObjectMapper json) {
}

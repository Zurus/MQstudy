package com.example.mq.connectlab;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * Этап 17: лаборатория Kafka Connect.
 *
 * <p>Standalone-приложение (без Spring Web) запускает сценарий против
 * ЖИВОГО кластера из compose-профиля {@code connect}:
 *
 * <pre>
 *   docker compose --profile connect up -d      # kafka + connect worker + postgres
 *   mvn -pl connect-lab spring-boot:run         # сценарий connect (все шаги)
 *   docker compose --profile connect down -v    # убрать
 * </pre>
 *
 * <p>Что показываем (сценарий {@code connect}, шаги [0]..[8]):
 * <ul>
 *   <li>worker + плагины (file, jdbc) — REST /plugins;</li>
 *   <li>source: file → topic (FileStreamSource) — и file-offsets: append, а не re-read;</li>
 *   <li>sink: topic → Postgres (JdbcSink) — таблица по schema, upsert по key;</li>
 *   <li>effectively-once: offsets sink-группы → 0 (KIP-106) → reprocess → строк не прибавилось;</li>
 *   <li>poison-запись (default tolerance=none) → task FAILED, поток замер;</li>
 *   <li>errors.tolerance=all + DLQ → поток идёт, poison в connect.dlq (с контекст-заголовками);</li>
 *   <li>pause/resume: записи копятся в топике (lag), после resume — все, без дублей;</li>
 *   <li>метрики worker'а + внутренние топики Connect (connect-offsets/connect-status).</li>
 * </ul>
 *
 * <p>Управление worker'ом — через REST API (8083), без kafka-connect-зависимостей
 * в лаборатории; «правда» проверяется независимо: Kafka (темы/offsets/lag) и
 * прямой SQL в Postgres.
 *
 * <p>Те же сценарии в автоматическом режиме (Testcontainers) —
 * {@code ConnectLabIntegrationTest} в src/test.
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class ConnectLabApplication {

    public static void main(String[] args) {
        SpringApplication.run(ConnectLabApplication.class, args);
    }
}

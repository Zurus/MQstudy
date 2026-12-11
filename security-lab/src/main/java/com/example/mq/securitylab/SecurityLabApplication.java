package com.example.mq.securitylab;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * Этап 15: лаборатория безопасности и отказоустойчивости.
 *
 * <p>Standalone-приложение (без Spring Web) запускает сценарий против
 * ЖИВОГО кластера из compose-профиля {@code security}:
 *
 * <pre>
 *   docker compose --profile security up -d        # поднять
 *   mvn -pl security-lab spring-boot:run --scenario kafka-secure
 *   mvn -pl security-lab spring-boot:run --scenario rabbit-secure
 *   mvn -pl security-lab spring-boot:run --scenario rabbit-quorum
 *   docker compose --profile security down         # убрать
 * </pre>
 *
 * <p>Сценарии:
 * <ul>
 *   <li>{@code kafka-secure} — SASL/PLAIN + TLS + ACL: producer пишет только
 *       в разрешённый топик, consumer читает только разрешённый,
 *       intruder отклонён; RF=3, min.insync.replicas=2, acks=all.</li>
 *   <li>{@code rabbit-secure} — AMQPS (TLS), per-service users, vhost'ы,
 *       минимальные permissions, guest удалён (анонимного доступа нет).</li>
 *   <li>{@code rabbit-quorum} — quorum queue на 3 узлах, publisher confirms,
 *       остановка одного узла, подтверждённые сообщения не теряются.</li>
 * </ul>
 *
 * <p>Те же сценарии в автоматическом режиме (Testcontainers, свои
 * кластеры) — интеграционные тесты в {@code src/test/java}.
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class SecurityLabApplication {

    public static void main(String[] args) {
        SpringApplication.run(SecurityLabApplication.class, args);
    }
}

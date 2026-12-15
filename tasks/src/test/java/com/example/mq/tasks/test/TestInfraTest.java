package com.example.mq.tasks.test;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Проверка САМОГО ТЕСТОВОГО МОДУЛЯ (P6): класспуть и инфраструктурные
 * классы на месте. БЕЗ Docker и без Spring-контекстов — всегда зелёный
 * (запускается и в {@code mvn test -pl tasks}, и в полном reactore).
 *
 * <p>Тесты заданий (TaskNN...Test) добавляются рядом (P7+), каждый —
 * с {@code @Tag("taskNN")} и
 * {@code @EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")}.
 */
class TestInfraTest {

    @Test
    @DisplayName("класспуть: видны все сервисы и common (живые контексты в тестовой JVM)")
    void classpath_containsServicesAndCommon() throws Exception {
        for (String cls : List.of(
                "com.example.mq.order.OrderApplication",
                "com.example.mq.payment.PaymentApplication",
                "com.example.mq.inventory.InventoryApplication",
                "com.example.mq.notification.NotificationApplication",
                "com.example.mq.audit.AuditApplication",
                "com.example.mq.common.EventEnvelope",
                "com.example.mq.common.OrderCreatedEvent",
                "com.example.mq.common.EventEnvelopeCodec")) {
            Class.forName(cls); // класс на класспути, иначе NoClassDefFoundError
        }
    }

    @Test
    @DisplayName("инфраструктурные классы модуля: TestPostgres/TestKafkaBroker/TestRabbitBroker/ServiceApps")
    void testHelpers_loadable() throws Exception {
        for (String cls : List.of(
                "com.example.mq.tasks.test.TestPostgres",
                "com.example.mq.tasks.test.TestKafkaBroker",
                "com.example.mq.tasks.test.TestRabbitBroker",
                "com.example.mq.tasks.test.ServiceApps",
                "com.example.mq.tasks.test.DockerCondition")) {
            Class.forName(cls);
        }
    }

    @Test
    @DisplayName("DockerCondition отвечает и без Docker-демона (нет Docker = skipped, не красный)")
    void dockerCondition_answers() {
        // Метод обязан вернуть boolean, а не падать, даже если Docker
        // отсутствует (тесты с Testcontainers пометятся skipped).
        Boolean available = DockerCondition.isDockerAvailable();
        assertThat(available).isNotNull();
    }

    @Test
    @DisplayName("ServiceApps: close() по пустому списку контекстов не падает")
    void serviceApps_closeWithoutContexts() {
        try (var apps = new ServiceApps()) {
            assertThat(apps.contexts()).isEmpty();
        }
    }
}

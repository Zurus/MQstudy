package com.example.mq.order.test;

import com.example.mq.common.MqProperties;
import com.example.mq.order.outbox.OutboxOrderEventPublisher;
import com.example.mq.order.outbox.OutboxProperties;
import com.example.mq.order.outbox.OutboxRelay;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Регрессийный тест (добавлен на этапе 7): Kafka-режим контекста
 * order-service должен подниматься.
 *
 * <p>Почему он существует: бён {@link MqProperties} исторически
 * регистрировался только в {@code RabbitConfig}
 * ({@code @EnableConfigurationProperties(MqProperties.class)}), а в Kafka-
 * режиме RabbitConfig выключен ({@code app.rabbitmq.enabled=false}) — и
 * Kafka-контекст умирал на старте ({@code KafkaOrderEventPublisher} и
 * Kafka-listener'ы требуют MqProperties). Теперь MqProperties +
 * OutboxProperties регистрируются в {@code KafkaConfig}.
 *
 * <p>Брокер/БД не нужны: KafkaTemplate/EntityManagerFactory создаются без
 * соединения, relay опросов не делает (poll-interval = 3600000 мс в тесте).
 */
@SpringBootTest(properties = {
        "app.rabbitmq.enabled=false",
        "app.kafka.enabled=true",
        "spring.kafka.bootstrap-servers=localhost:59999",
        "spring.flyway.enabled=false",
        "spring.jpa.hibernate.ddl-auto=none",
        "spring.jpa.database-platform=org.hibernate.dialect.PostgreSQLDialect",
        "spring.datasource.url=jdbc:postgresql://localhost:59999/nonexistent",
        "spring.datasource.username=x",
        "spring.datasource.password=x",
        // relay: чтобы не стучался в несуществующую БД во время теста
        "app.outbox.poll-interval=3600000",
        "spring.rabbitmq.host=localhost",
        "spring.rabbitmq.port=59998",
        "logging.level.root=WARN",
        "logging.level.org.apache.kafka=WARN",
        "logging.level.org.springframework.kafka=WARN"
})
class KafkaModeContextSmokeTest {

    @Autowired
    private ApplicationContext ctx;

    @Test
    void kafkaModeContextLoads() {
        assertThat(ctx.getBeanNamesForType(MqProperties.class))
                .as("MqProperties bean в Kafka-режиме")
                .isNotEmpty();
        assertThat(ctx.getBeanNamesForType(OutboxProperties.class))
                .as("OutboxProperties bean в Kafka-режиме")
                .isNotEmpty();
        // из outbox (этап 7): реализация OrderEventPublisher + relay
        assertThat(ctx.getBeanNamesForType(OutboxOrderEventPublisher.class)).isNotEmpty();
        assertThat(ctx.getBeanNamesForType(OutboxRelay.class)).isNotEmpty();
        assertThat(ctx.containsBean("kafkaOrderEventPublisher"))
                .as("KafkaOrderEventPublisher (OrderEventSender) в Kafka-режиме")
                .isTrue();
    }
}

package com.example.mq.payment.api;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.RabbitConstants;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Этап 9: E2E наблюдаемости (Docker-зависим, пропускается без Docker-демона):
 *
 * <ul>
 *   <li>HTTP: заголовок X-Correlation-Id возвращается в ответе; без него —
 *       сгенерирован UUID; MDC работает в REST-линии (CorrelationIdFilter);</li>
 *   <li>RabbitMQ: correlationId из AMQP-заголовка проходит через consumer и
 *       в публикуемый PaymentCompleted (заголовок уходящего сообщения);</li>
 *   <li>логи: строки обработчика содержат correlationId (MDC/поля логов);</li>
 *   <li>метрики: /actuator/prometheus отдаёт mq_consumer_messages_received,
 *       mq_consumer_processed{outcome="success"}, mq_producer_messages_sent —
 *       Prometheus-формат exposition для профиля observability.</li>
 * </ul>
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ObservabilityIntegrationTest {

    static final PostgreSQLContainer<?> PG =
            new PostgreSQLContainer<>("postgres:16-alpine").withDatabaseName("paymentdb");

    static final RabbitMQContainer RABBIT =
            new RabbitMQContainer("rabbitmq:3.13-management-alpine");

    static {
        if (DockerClientFactory.instance().isDockerAvailable()) {
            PG.start();
            RABBIT.start();
        }
    }

    @DynamicPropertySource
    static void datasource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", PG::getJdbcUrl);
        registry.add("spring.datasource.username", PG::getUsername);
        registry.add("spring.datasource.password", PG::getPassword);
        registry.add("spring.rabbitmq.host", RABBIT::getHost);
        registry.add("spring.rabbitmq.port", RABBIT::getAmqpPort);
        registry.add("spring.rabbitmq.username", () -> "guest");
        registry.add("spring.rabbitmq.password", () -> "guest");
    }

    private static final String CAPTURED_QUEUE = "test.observability.payment-completed";

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private RabbitAdmin rabbitAdmin;

    @Autowired
    private ObjectMapper objectMapper;

    private ListAppender<ILoggingEvent> logAppender;

    @BeforeEach
    void attachLogAppender() {
        Logger root = (Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
        logAppender = new ListAppender<>();
        logAppender.start();
        root.addAppender(logAppender);
    }

    @AfterEach
    void detachLogAppender() {
        if (logAppender != null) {
            ((LoggerContext) LoggerFactory.getILoggerFactory()).getLogger(Logger.ROOT_LOGGER_NAME)
                    .detachAppender(logAppender);
            logAppender.stop();
        }
    }

    private static HttpEntity<Map<String, Object>> jsonBody(Map<String, Object> body, String correlationId) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
        if (correlationId != null) {
            headers.set("X-Correlation-Id", correlationId);
        }
        return new HttpEntity<>(body, headers);
    }

    @Test
    void httpCorrelationId_returnedOrGenerated() {
        // 1) клиентский id возвращается как есть
        ResponseEntity<Map> withHeader = rest.postForEntity(
                "/api/payments",
                jsonBody(Map.of("orderId", UUID.randomUUID().toString(), "amount", "250.00"),
                        "cid-http-1"),
                Map.class);
        assertThat(withHeader.getStatusCode().value()).isEqualTo(201);
        assertThat(withHeader.getHeaders().getFirst("X-Correlation-Id")).isEqualTo("cid-http-1");

        // 2) без заголовка — сгенерирован UUID (и возвращён клиенту)
        ResponseEntity<Map> withoutHeader = rest.postForEntity(
                "/api/payments",
                jsonBody(Map.of("orderId", UUID.randomUUID().toString(), "amount", "250.00"), null),
                Map.class);
        String generated = withoutHeader.getHeaders().getFirst("X-Correlation-Id");
        assertThat(generated).isNotNull();
        assertThat(UUID.fromString(generated).toString()).isEqualTo(generated);
    }

    @Test
    void rabbitCorrelationId_endToEnd_inMessageLogsAndMetrics() throws Exception {
        // ловим уходящий PaymentCompleted на тестовую очередь
        Queue testQueue = new Queue(CAPTURED_QUEUE, true);
        DirectExchange exchange = new DirectExchange(RabbitConstants.EXCHANGE);
        rabbitAdmin.declareQueue(testQueue);
        rabbitAdmin.declareExchange(exchange);
        rabbitAdmin.declareBinding(BindingBuilder.bind(testQueue)
                .to(exchange).with(RabbitConstants.PAYMENT_COMPLETED_ROUTING_KEY));

        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = OrderCreatedEvent.forOrder(
                orderId, "customer-1", new BigDecimal("100.00"), "cid-e2e-rabbit");
        String body = objectMapper.writeValueAsString(event);

        rabbitTemplate.convertAndSend(RabbitConstants.EXCHANGE,
                RabbitConstants.ORDER_CREATED_ROUTING_KEY, body, message -> {
                    message.getMessageProperties()
                            .setContentType("application/json");
                    // заголовок ставит ConfirmingPublisher в проде — здесь
                    // имитируем «взрослого» продюсера (этап 9)
                    message.getMessageProperties()
                            .setHeader(RabbitConstants.CORRELATION_ID_HEADER, "cid-e2e-rabbit");
                    return message;
                });

        // ждём PaymentCompleted с НАШЕМ correlationId (listener асинхронный)
        org.springframework.amqp.core.Message received =
                awaitMessage(cid -> "cid-e2e-rabbit".equals(
                        cid));

        assertThat(received).as("PaymentCompleted получен и несёт correlationId из заголовка").isNotNull();
        String published = new String(received.getBody(), java.nio.charset.StandardCharsets.UTF_8);
        assertThat(published).contains("cid-e2e-rabbit"); // поле конверта уходящего события

        // логи: обработчик пишет correlationId (MDC [cid:...] в паттерне + поле в сообщении)
        assertThat(logAppender.list)
                .anySatisfy(e -> assertThat(e.getFormattedMessage())
                        .contains("cid-e2e-rabbit"));

        // метрики: Prometheus-format exposition на /actuator/prometheus
        String prometheus = rest.getForObject("/actuator/prometheus", String.class);
        assertThat(prometheus)
                .as("consumer: получено сообщение")
                .contains(Pattern.quote("mq_consumer_messages_received_total{service=\"payment-service\"}"));
        assertThat(prometheus)
                .as("consumer: успешная обработка")
                .containsPattern("mq_consumer_processed_total\\{outcome=\"success\",service=\"payment-service\"\\} [0-9.]+");
        assertThat(prometheus)
                .as("producer: подтверждённая публикация (PaymentCompleted)")
                .containsPattern("mq_producer_messages_sent_total\\{.*destination=\"orders\\.exchange\".*\\} [0-9.]+");
    }

    /** Поле сообщения с нужным correlationId из заголовка (poll до 15s). */
    private org.springframework.amqp.core.Message awaitMessage(
            java.util.function.Function<Object, Boolean> predicate) throws Exception {
        long deadline = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < deadline) {
            org.springframework.amqp.core.Message m = rabbitTemplate.receive(CAPTURED_QUEUE, 500);
            if (m != null) {
                Object cid = m.getMessageProperties()
                        .getHeader(RabbitConstants.CORRELATION_ID_HEADER);
                if (predicate.apply(cid)) {
                    return m;
                }
            }
            Thread.sleep(100);
        }
        return null;
    }
}

package com.example.mq.inventory.events;

import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.RabbitConstants;
import com.example.mq.common.metrics.ConsumerMetrics;
import com.example.mq.inventory.service.InventoryService;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.MDC;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageProperties;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * Unit-тесты RabbitMQ-консумера OrderCreated (этап 4, расширено 9).
 *
 * <p>Поведение по Javadoc класса: auto-ack-consumer «листать-и-логировать» —
 * <ul>
 *   <li>успех → делегирует InventoryService;</li>
 *   <li>poison (нечитаемое JSON) → логируется, сервис НЕ вызывается,
 *       исключение НЕ бросается (сообщение всё равно ack'нется);</li>
 *   <li>сбой сервиса (например, БД недоступна) → ПОГЛОЩАЕТСЯ: один
 *       consumer не роняет доставку остальным (у каждого своя очередь);</li>
 *   <li>correlationId из AMQP-заголовка в MDC на время обработки,
 *       после — MDC чист;</li>
 *   <li>метрики received/processed через ConsumerMetrics (этап 9).</li>
 * </ul>
 */
@ExtendWith(MockitoExtension.class)
class OrderCreatedListenerTest {

    private static final String SERVICE = "inventory-service";

    @Mock
    private InventoryService inventoryService;

    private ObjectMapper objectMapper;
    private SimpleMeterRegistry registry;
    private OrderCreatedListener listener;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        registry = new SimpleMeterRegistry();
        listener = new OrderCreatedListener(
                objectMapper, inventoryService, new ConsumerMetrics(registry, SERVICE));
    }

    private static Message rabbitMessage(byte[] body, String correlationId) {
        MessageProperties props = new MessageProperties();
        if (correlationId != null) {
            props.setHeader(RabbitConstants.CORRELATION_ID_HEADER, correlationId);
        }
        return MessageBuilder.withBody(body).andProperties(props).build();
    }

    private static byte[] validBody(OrderCreatedEvent event) throws Exception {
        return new ObjectMapper().registerModule(new JavaTimeModule()).writeValueAsBytes(event);
    }

    private double counterCount(String name, String... tagPairs) {
        var c = registry.get(name);
        for (int i = 0; i < tagPairs.length; i += 2) {
            c = c.tags(tagPairs[i], tagPairs[i + 1]);
        }
        var counter = c.counter();
        return counter == null ? 0.0 : counter.count();
    }

    @Test
    void happyPath_delegatesToService() throws Exception {
        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = OrderCreatedEvent.forOrder(
                orderId, "cust-1", new BigDecimal("19.99"), "prod-1", 1, "web", "cid-happy");

        listener.onMessage(rabbitMessage(validBody(event), "cid-happy"));

        verify(inventoryService).processOrderCreated(event);
        // метрики: принято 1, обработано успешно 1, ошибок нет
        assertThat(counterCount("mq.consumer.messages.received", "service", SERVICE)).isEqualTo(1.0);
        assertThat(counterCount("mq.consumer.processed",
                "service", SERVICE, "outcome", "success")).isEqualTo(1.0);
    }

    @Test
    void poisonMessage_serviceNotCalled_andNoException() {
        Message broken = rabbitMessage(
                "this is not json {".getBytes(StandardCharsets.UTF_8), "cid-poison");

        assertThatCode(() -> listener.onMessage(broken)).doesNotThrowAnyException();

        verify(inventoryService, never()).processOrderCreated(any());
        assertThat(counterCount("mq.consumer.processed",
                "service", SERVICE, "outcome", "error")).isEqualTo(1.0);
        assertThat(counterCount("mq.consumer.errors",
                "service", SERVICE, "type", "poison")).isEqualTo(1.0);
    }

    @Test
    void serviceFailure_isSwallowed_messageAckedAnyway() throws Exception {
        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = OrderCreatedEvent.forOrder(
                orderId, "cust-1", BigDecimal.TEN, "prod-1", 1, "web", "cid-fail");

        doThrow(new IllegalStateException("DB down (transient failure)"))
                .when(inventoryService).processOrderCreated(any());

        // auto-ack-режим: listener НЕ должен пробрасывать исключение наружу —
        // иначе broker requeue/блокирует поток; сбой виден по логам и метрикам
        assertThatCode(() -> listener.onMessage(rabbitMessage(validBody(event), "cid-fail")))
                .doesNotThrowAnyException();

        verify(inventoryService).processOrderCreated(event);
        assertThat(counterCount("mq.consumer.processed",
                "service", SERVICE, "outcome", "error")).isEqualTo(1.0);
        assertThat(counterCount("mq.consumer.errors",
                "service", SERVICE, "type", "unexpected")).isEqualTo(1.0);
    }

    @Test
    void correlationId_mdcSetDuringProcessing_andClearedAfter() throws Exception {
        UUID orderId = UUID.randomUUID();
        // correlationId в теле события отсутствует — берётся из AMQP-заголовка
        OrderCreatedEvent event = OrderCreatedEvent.forOrder(
                orderId, "cust-1", BigDecimal.ONE, "prod-1", 1, "web", null);

        AtomicReference<Map<String, String>> mdcDuring =
                new AtomicReference<>(Map.of());
        doAnswer(inv -> {
            var mdc = MDC.getCopyOfContextMap();
            mdcDuring.set(mdc == null ? Map.of() : Map.copyOf(mdc));
            return null;
        }).when(inventoryService).processOrderCreated(any());

        listener.onMessage(rabbitMessage(validBody(event), "cid-mdc-1"));

        // во время обработки correlationId был в MDC (лог строки видит [cid:...])
        assertThat(mdcDuring.get()).containsEntry("correlationId", "cid-mdc-1");
        // после — MDC чист (поток listener'а переиспользуется)
        assertThat(MDC.get("correlationId")).isNull();
    }
}

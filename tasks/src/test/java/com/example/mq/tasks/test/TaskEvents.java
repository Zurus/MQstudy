package com.example.mq.tasks.test;

import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.RabbitConstants;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Валидные OrderCreated-события для ПРЯМОЙ AMQP-публикации в очереди
 * (задачи 04–09: «кинуть» событие в очередь payments.order-created /
 * notifications.order-events мимо order-service).
 *
 * <p>Сериализация — как в сервисах (ISO-8601 для Instant), заголовок
 * {@code __TypeId__} — как ставит Jackson2JsonMessageConverter
 * (референсные полиглотовые listeners отличают тип события по нему).
 */
public final class TaskEvents {

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private TaskEvents() {
    }

    /** JSON-тело валидного OrderCreated (товар product-1, кол-во 1). */
    public static byte[] orderCreatedJson(UUID orderId, String customerId,
                                          BigDecimal amount, String correlationId) {
        try {
            return MAPPER.writeValueAsBytes(OrderCreatedEvent.forOrder(
                    orderId, customerId, amount, "product-1", 1, correlationId));
        } catch (Exception e) {
            throw new IllegalStateException("Не удалось сериализовать OrderCreated", e);
        }
    }

    /** Заголовки валидного OrderCreated (__TypeId__ — тип события). */
    public static Map<String, Object> orderCreatedHeaders() {
        Map<String, Object> headers = new HashMap<>();
        headers.put(RabbitConstants.TYPE_ID_HEADER, OrderCreatedEvent.class.getName());
        return headers;
    }

    /** Битый JSON («яд» для poison-тестов). */
    public static byte[] poison(String extra) {
        return ("{{{ not-a-json " + extra).getBytes(StandardCharsets.UTF_8);
    }
}

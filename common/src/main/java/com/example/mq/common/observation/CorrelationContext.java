package com.example.mq.common.observation;

import com.example.mq.common.EventEnvelopeCodec;
import com.example.mq.common.KafkaConstants;
import com.example.mq.common.RabbitConstants;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.slf4j.MDC;
import org.springframework.amqp.core.Message;

import java.nio.charset.StandardCharsets;

/**
 * Этап 9: сквозной correlationId в логах (MDC) и извлечение его из
 * сообщений.
 *
 * <p>CorrelationId — идентификатор ВСЕГО СЦЕНАРИЯ (одного «заказа» и всех
 * его событий: OrderCreated -> PaymentCompleted -> InventoryReserved ->
 * ...). Он создаётся в REST-запросе (заголовок X-Correlation-Id или
 * генерируется), живёт в каждом событии (поле конверта) и в заголовках
 * сообщений (Kafka: {@code x-correlation-id}, RabbitMQ: {@code correlationId}),
 * а на время обработки сообщения кладётся в SLF4J MDC — тогда в КАЖДОМ
 * логе текущего треда (паттерн {@code [cid:%X{correlationId:-}]}) виден
 * id сценария:
 *
 * <pre>
 *   10:00:00.123 INFO  [http-nio-8080-exec-1] [cid:7f3a...] - Creating order ...
 *   10:00:00.456 INFO  [kafka-consumer-1]     [cid:7f3a...] - Received message from Kafka ...
 *   10:00:00.457 INFO  [kafka-consumer-1]     [cid:7f3a...] - Payment processed ...
 * </pre>
 *
 * <p>Отличие от eventId: eventId уникален на СООБЩЕНИЕ, correlationId
 * общий для ВСЕХ сообщений сценария (и для HTTP-запроса, с которого всё
 * началось). Поиск «все логи одного заказа» = grep по correlationId.
 *
 * <p>MDC обязателен к удалению (finally): listener-потоки переиспользуются,
 * и «чужой» cid в MDC даст ложную связь в логах следующего сообщения.
 */
public final class CorrelationContext {

    /** Ключ MDC (виден в logback-паттерне как %X{correlationId}). */
    public static final String MDC_KEY = "correlationId";

    /** HTTP-заголовок, которым REST-клиент задаёт (или получает сгенерированный) id сценария. */
    public static final String HTTP_HEADER = "X-Correlation-Id";

    /** Lenient-ридер для fallback-извлечения поля из JSON (битое тело — null, не ошибка). */
    private static final ObjectMapper READER = EventEnvelopeCodec.defaultMapper();

    private CorrelationContext() {
    }

    /**
     * Поставить correlationId в MDC текущего треда (null/пусто — не трогаем).
     * Вызывается НА ВХОДЕ в обработку (HTTP-запрос, Kafka/Rabbit-сообщение).
     */
    public static void begin(String correlationId) {
        if (correlationId != null && !correlationId.isBlank()) {
            MDC.put(MDC_KEY, correlationId);
        }
    }

    /** Убрать correlationId из MDC — в finally, после завершения обработки. */
    public static void end() {
        MDC.remove(MDC_KEY);
    }

    /** Текущий correlationId в MDC (null, если не установлен). */
    public static String current() {
        return MDC.get(MDC_KEY);
    }

    /**
     * CorrelationId Kafka-сообщения: заголовок {@code x-correlation-id}
     * (этап 9), fallback — поле {@code correlationId} в теле (конверт
     * и legacy-формат держат его в корне). Источников нет — null.
     */
    public static String fromKafka(Headers headers, String bodyJson) {
        Header h = headers == null ? null
                : headers.lastHeader(KafkaConstants.CORRELATION_ID_HEADER);
        if (h != null && h.value() != null && h.value().length > 0) {
            return new String(h.value(), StandardCharsets.UTF_8);
        }
        return fromJson(bodyJson);
    }

    /**
     * CorrelationId RabbitMQ-сообщения: AMQP-заголовок {@code correlationId}
     * (ставит ConfirmingPublisher, этап 9), fallback — поле в JSON-теле.
     */
    public static String fromRabbit(Message message) {
        Object h = message.getMessageProperties()
                .getHeader(RabbitConstants.CORRELATION_ID_HEADER);
        if (h != null && !h.toString().isBlank()) {
            return h.toString();
        }
        return fromJson(new String(message.getBody(), StandardCharsets.UTF_8));
    }

    /**
     * Lenient-извлечение поля {@code correlationId} из JSON (корень объекта —
     * и в конверте, и в legacy-формате оно лежит в корне). Любая ошибка
     * разбора — null: извлечение id не должно ломать обработку.
     */
    public static String fromJson(String json) {
        if (json == null || json.isBlank()) {
            return null;
        }
        try {
            JsonNode root = READER.readTree(json);
            JsonNode cid = root.path("correlationId");
            return cid.isTextual() && !cid.asText().isBlank() ? cid.asText() : null;
        } catch (Exception e) {
            return null;
        }
    }
}

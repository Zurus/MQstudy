package com.example.mq.common.observation;

import org.apache.kafka.common.header.Headers;
import org.springframework.amqp.core.Message;

/**
 * ЗАГЛУШКА (ветка learn, P5): correlation-контекст (MDC) вырезан —
 * восстанавливается в задаче 23 (X-Correlation-Id в MDC, логи с [cid]).
 *
 * <p>Эталон:
 * <pre>
 *   git show reference/v1.0:common/src/main/java/com/example/mq/common/observation/CorrelationContext.java
 * </pre>
 *
 * <p>Константы MDC_KEY/HTTP_HEADER сохранены (контракт логирования и
 * заголовка). Все методы — заглушки: любой вызов бросает
 * UnsupportedOperationException с подсказкой задачи.
 */
public final class CorrelationContext {

    /** Ключ MDC (pattern логирования: [%X{correlationId}]). */
    public static final String MDC_KEY = "correlationId";

    /** HTTP-заголовок сквозного id. */
    public static final String HTTP_HEADER = "X-Correlation-Id";

    private CorrelationContext() {
    }

    /** Заглушка: поставить correlationId в MDC — задача 23. */
    public static void begin(String correlationId) {
        throw new UnsupportedOperationException(
                "задача 23: correlationId в MDC (логи) — begin()");
    }

    /** Заглушка: снять correlationId с MDC — задача 23. */
    public static void end() {
        throw new UnsupportedOperationException(
                "задача 23: correlationId в MDC (логи) — end()");
    }

    /** Заглушка: текущий correlationId из MDC — задача 23. */
    public static String current() {
        throw new UnsupportedOperationException(
                "задача 23: correlationId в MDC (логи) — current()");
    }

    /** Заглушка: correlationId из Kafka-headers/тела — задача 23. */
    public static String fromKafka(Headers headers, String bodyJson) {
        throw new UnsupportedOperationException(
                "задача 23: correlationId из Kafka-сообщения (headers/Envelope)");
    }

    /** Заглушка: correlationId из Rabbit-сообщения — задача 23. */
    public static String fromRabbit(Message message) {
        throw new UnsupportedOperationException(
                "задача 23: correlationId из Rabbit-сообщения (headers/Envelope)");
    }

    /** Заглушка: correlationId из JSON конверта — задача 23. */
    public static String fromJson(String json) {
        throw new UnsupportedOperationException(
                "задача 23: correlationId из JSON конверта");
    }
}

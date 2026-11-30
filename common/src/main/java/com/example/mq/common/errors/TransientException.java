package com.example.mq.common.errors;

/**
 * Временная (retryable) ошибка обработки сообщения: проблема может
 * пройти сама (шлюз временно недоступен, БД «затупила», timeout).
 *
 * Политика consumer'а: НЕ ack, НЕ сразу DLQ — отправить сообщение
 * в retry-очередь с задержкой (exponential backoff),
 * количество попыток ограничено. После исчерпания — DLQ.
 *
 * Пример: платёжный шлюз временно недоступен.
 */
public class TransientException extends RuntimeException {

    public TransientException(String message) {
        super(message);
    }

    public TransientException(String message, Throwable cause) {
        super(message, cause);
    }
}

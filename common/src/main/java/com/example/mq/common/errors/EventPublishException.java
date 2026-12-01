package com.example.mq.common.errors;

/**
 * Ошибка на стороне PUBLISHER: событие НЕ доставлено брокеру
 * (сбой транспорта, broker nack, timeout ожидания publisher confirm).
 *
 * Бросается OrderEventPublisher/PaymentEventPublisher. Для REST-вызова,
 * инициировавшего публикацию, это означает 5xx: клиент узнаёт о проблеме
 * сразу, событие НЕ считается доставленным (нет «молчаливой потери»).
 * (Полная атомарность «запись в БД + публикация» — transactional outbox, этап 5.)
 */
public class EventPublishException extends RuntimeException {

    public EventPublishException(String message) {
        super(message);
    }

    public EventPublishException(String message, Throwable cause) {
        super(message, cause);
    }
}

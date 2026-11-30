package com.example.mq.common.errors;

/**
 * Перманентная (non-retryable) ошибка обработки сообщения: повторить
 * попытку бессмысленно — ошибка в данных/бизнесе, а не в инфраструктуре.
 *
 * Политика consumer'а: БЕЗ retry, сразу явно отклонить сообщение
 * (basicNack requeue=false) -> dead-letter queue, для ручного разбора.
 *
 * Пример: платёж отклонён шлюзом (insufficient funds) — сколько ни
 * повторяй, отклонят снова.
 */
public class NonRetryableException extends RuntimeException {

    public NonRetryableException(String message) {
        super(message);
    }

    public NonRetryableException(String message, Throwable cause) {
        super(message, cause);
    }
}

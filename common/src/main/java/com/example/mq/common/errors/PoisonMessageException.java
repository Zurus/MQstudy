package com.example.mq.common.errors;

/**
 * «Отравленное» сообщение: тело не соответствует контракту (битый JSON,
 * неизвестная/неверная структура) — его невозможно разобрать вообще,
 * поэтому повторная доставка тоже ничего не изменит.
 *
 * Политика consumer'а: как NonRetryableException — сразу DLQ,
 * без retry. Сообщение остаётся в DLQ для ручного разбора
 * (почему оно так появилось: старая версия продюсера, баг, отладочный POST).
 */
public class PoisonMessageException extends NonRetryableException {

    public PoisonMessageException(String message, Throwable cause) {
        super(message, cause);
    }
}

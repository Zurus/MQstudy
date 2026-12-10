package com.example.mq.common.resilience;

import com.example.mq.common.errors.TransientException;

/**
 * Этап 14: вызов отклонён, потому что circuit breaker ОТКРЫТ (зависимый
 * сервис только что «лег» — больше не давим его, даём восстановиться).
 *
 * <p>Наследует {@link TransientException} осознанно: для consumer-
 * пайплайна это retryable-ошибка — сообщение уйдёт в bounded retry
 * с backoff (1s/2s/4s), и повторная попытка ляжет ПОСЛЕ того, как
 * breaker пройдёт half-open и проверит, жив ли сервис. То есть
 * «fail fast + повтор позже» — без единого лишнего запроса к мёртвой
 * зависимости.
 *
 * <p>Важно: НЕ NonRetryableException — сервис мог восстановиться в
 * любой момент, отказывать в событии навсегда нельзя.
 */
public class CircuitBreakerOpenException extends TransientException {

    public CircuitBreakerOpenException(String message) {
        super(message);
    }
}

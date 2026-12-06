package com.example.mq.common.recovery;

import java.util.Map;

/**
 * Этап 8F (recovery): точка расширения сводки восстановления
 * ({@code GET /internal/recovery}).
 *
 * <p>Общий контроллер (common) знает только процесс: время старта, uptime.
 * Служебные компоненты сервиса (outbox в order-service, позже — другие
 * агрегаторы событий) добавляют СВОЮ часть сводки, зарегистрировав бён
 * этого интерфейса в своём контексте. Пример:
 * {@code OutboxRecoveryStatus} (order-service) — статус PENDING/FAILED
 * записей, пауза relay, последний publish, счётчики replay.
 *
 * <p>Контракт: {@link #status()} не должен бросать исключений наружу
 * (БД/брокер могут быть недоступны именно в тот момент, когда оператор
 * смотрит сводку после сбоя) — компонент сам оборачивает вызовы в
 * try/catch и возвращает null/пустые значения.
 */
public interface RecoveryStatusProvider {

    /** Короткое имя компонента (ключ в ответе, например "outbox"). */
    String name();

    /** Состояние компонента для восстановления (map — JSON-совместимое). */
    Map<String, Object> status();
}

package com.example.mq.order.outbox;

/**
 * Этап 7 (transactional outbox): статус записи outbox.
 *
 * <ul>
 *   <li>{@link #PENDING} — записана в бизнес-транзакции, ждёт публикации
 *       relay (или пауза между попытками: nextRetryAt ещё в будущем);</li>
 *   <li>{@link #PROCESSED} — relay опубликовал событие в Kafka (с
 *       подтверждением брокера) и закоммитил пометку;</li>
 *   <li>{@link #FAILED} — relay исчерпал попытки (retryCount >= max) или
 *       payload неисправим (повреждён/неизвестный тип) — запись остаётся
 *       в таблице для ручной инспекции/повтора (см. README «Этап 7»).</li>
 * </ul>
 */
public enum OutboxStatus {
    PENDING,
    PROCESSED,
    FAILED
}

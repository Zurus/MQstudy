package com.example.mq.order.outbox;

import java.util.List;

/**
 * Этап 8F (recovery): результат replay'а необработанных outbox-записей
 * (REST-ответ {@code POST /internal/outbox/replay}).
 *
 * @param requested   сколько записей выбрано (по ids или «все необработанные»)
 * @param republished сколько reпубликовано в Kafka (с подтверждением брокера)
 *                    и помечено PROCESSED
 * @param skipped     сколько пропущено сознательно (уже PROCESSED —
 *                    идемпотентный no-op; FAILED без includeFailed — защита
 *                    от случайного «всё подряд»)
 * @param failed      записи, которые не удалось reпубликовать
 *                    (формат {@code "<id>: причина"} — брокер не подтвердил,
 *                    payload неисправим и т.п.)
 */
public record OutboxReplayResult(int requested, int republished, int skipped,
                                 List<String> failed) {
}

package com.example.mq.common.dlq;

import java.util.List;

/**
 * Этап 8C: результат операции replay (REST-ответ
 * {@code POST /internal/dlq/{dltTopic}/replay}).
 *
 * @param requested   сколько записей выбрано (по eventIds или «все»)
 * @param republished сколько перепубликовано в исходный топик
 * @param failed      eventId'ы, которые не удалось перепубликовать
 * @param records     ВСЕ текущие записи DLT (для инспекции; у каждой —
 *                    флаг replayed)
 */
public record ReplayResult(int requested, int republished,
                           List<String> failed, List<DlqRecord> records) {
}

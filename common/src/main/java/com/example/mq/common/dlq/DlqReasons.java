package com.example.mq.common.dlq;

/**
 * Коды причин попадания сообщения в DLT (этап 8C). Единый словарь для всех
 * сервисов: по коду видно, ЧТО именно случилось, и можно ли вообще replay:
 *
 * <ul>
 *   <li>{@link #INVALID_JSON} — тело не является валидным JSON / не
 *       соответствует формату. Replay той же записи ничего не изменит —
 *       нужен фикс источника (или ручная правка в DLT, если инструмент
 *       позволяет);</li>
 *   <li>{@link #UNKNOWN_EVENT_TYPE} — заголовок x-event-type с типом, которого
 *       нет в общем словаре {@link com.example.mq.common.KafkaConstants#KNOWN_EVENT_TYPES}
 *       (новый producer, старые consumer'ы). Replay бесполезен, пока consumer
 *       не обновлён;</li>
 *   <li>{@link #SCHEMA_VIOLATION} — JSON валидный, но обязательных полей
 *       контракта нет (eventId/orderId/...). Replay той же записи бесполезен;</li>
 *   <li>{@link #BUSINESS_RULE_VIOLATION} — поля есть, но нарушает бизнес-
 *       правило (quantity <= 0, amount < 0). Replay бесполезен без изменения
 *       данных;</li>
 *   <li>{@link #RETRY_EXHAUSTED} — transient-сбой (БД, шлюз, broker не
 *       подтвердил) и bounded retry исчерпан. ЭТО главный кандидат на replay:
 *       после устранения причины (БД вернулась, код задеплоен) событие
 *       обработается успешно и ровно один раз (идемпотентность по eventId);</li>
 *   <li>{@link #NON_RETRYABLE} — NonRetryableException (шлюз отклонил,
 *       бизнес-отказ). Replay имеет смысл только после изменения данных/решения;</li>
 *   <li>{@link #UNEXPECTED} — непредвиденное исключение (баг, NPE). После фикса
 *       кода replay — нормальная операция.</li>
 * </ul>
 */
public final class DlqReasons {

    public static final String INVALID_JSON = "INVALID_JSON";
    public static final String UNKNOWN_EVENT_TYPE = "UNKNOWN_EVENT_TYPE";
    public static final String SCHEMA_VIOLATION = "SCHEMA_VIOLATION";
    /**
     * Этап 8D: версия схемы события (eventVersion) вне диапазона
     * [oldest, current], который consumer понимает (см. EventContracts).
     * НЕ retryable: повтор доставки той же версии ничего не изменит —
     * запись в DLQ сразу (отдельно от SCHEMA_VIOLATION: причина другая —
     * не битое поле, а несуществующая/слишком новая версия схемы).
     */
    public static final String UNSUPPORTED_EVENT_VERSION = "UNSUPPORTED_EVENT_VERSION";
    public static final String BUSINESS_RULE_VIOLATION = "BUSINESS_RULE_VIOLATION";
    public static final String RETRY_EXHAUSTED = "RETRY_EXHAUSTED";
    public static final String NON_RETRYABLE = "NON_RETRYABLE";
    public static final String UNEXPECTED = "UNEXPECTED";

    /**
     * Форматирует заголовок DLT: {@code "CODE: detail"}.
     * Код — машинная часть (первые символы до " : "), detail — для человека.
     */
    public static String reason(String code, String detail) {
        String d = detail == null ? "" : detail;
        if (d.length() > 300) {
            d = d.substring(0, 300) + "...";
        }
        return d.isEmpty() ? code : code + ": " + d;
    }

    /** Извлекает код из заголовка причины (или null, если заголовок пуст). */
    public static String codeOf(String reason) {
        if (reason == null || reason.isBlank()) {
            return null;
        }
        int idx = reason.indexOf(':');
        String code = (idx > 0 ? reason.substring(0, idx) : reason).trim();
        return code.isBlank() ? null : code;
    }

    private DlqReasons() {
    }
}

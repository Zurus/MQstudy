package com.example.mq.common;

import java.util.Map;

/**
 * Реестр контрактов событий (этап 8D): для каждого eventType — поддерживаемый
 * диапазон версий схемы payload'а и класс, в который consumer преобразует
 * payload.
 *
 * <p>Версионирование схемы payload'а (semver-lite, только мажорные/минорные
 * инт-номера, без патч — патч-изменения схемы не нужны):
 *
 * <ul>
 *   <li><b>OrderCreated</b> — v1 (этап 5): orderId, customerId, amount;
 *       v2 (этап 8): + productId, quantity;
 *       v3 (этап 8D): + channel (опционально) — пример «добавили
 *       опциональное поле»; v4 (этап 12): + discountCode (опционально) —
 *       шаг уже под контролем JSON Schema (contract/schemas).</li>
 *   <li><b>PaymentCompleted</b> — v1 (этап 5): paymentId, orderId, amount;
 *       v2 (этап 8): + productId, quantity.</li>
 *   <li><b>InventoryReserved</b> — v1 (этап 4): orderId;
 *       v2 (этап 8): + productId, quantity.</li>
 *   <li><b>остальные типы</b> (OrderPaid, OrderCancelled, OrderFailed,
 *       PaymentRefunded) — v1;</li>
 *   <li><b>InventoryFailed</b> — v1 (legacy): orderId, reason (free-form);
 *       v2 (этап 12): + failureCode (опционально, enum [OUT_OF_STOCK]) —
 *       «добавили новое опциональное поле с enum»; v3 (этап 12): + значение
 *       enum (BACKORDER) — «добавили новое значение enum».</li>
 *   <li><b>OrderConfirmed</b> — НОВЫЙ тип (этап 8D, v1): подтверждение заказа
 *       (saga завершена успешно). Пример «добавили новый eventType»: старые
 *       consumer'ы не знают тип — для них это UNKNOWN_EVENT_TYPE (DLQ у
 *       конкретного consumer'а, но каждый consumer решает для себя:
 *       order/payment/inventory типы знают, notification/audit — типно-
 *       агностичны и просто копируют запись).</li>
 * </ul>
 *
 * <p>Правила эволюции (подробнее — README, этап 8D):
 * <ol>
 *   <li>только дополнять payload (новые ОПЦИОНАЛЬНЫЕ поля) и поднимать
 *       eventVersion;</li>
 *   <li>никаких удалений/переименований/смены типов полей — это BREAKING
 *       (новый eventType или новый мажорный, который старые consumer'ы не
 *       понимают);</li>
 *   <li>consumer объявляет диапазон [oldest, current]: версия вне диапазона ->
 *       DLQ (UNSUPPORTED_EVENT_VERSION), а не «тихая игнорация».</li>
 * </ol>
 */
public final class EventContracts {

    private EventContracts() {
    }

    /** Статус версии относительно контракта типа. */
    public enum VersionStatus {
        /** Версия в [oldest, current] — consumer её понимает. */
        SUPPORTED,
        /** Версия известна по типу, но вне диапазона consumer'а -> DLQ. */
        UNSUPPORTED,
        /** Тип не в реестре -> DLQ (UNKNOWN_EVENT_TYPE). */
        UNKNOWN_TYPE
    }

    /**
     * Контракт одного eventType.
     *
     * @param eventType      заголовок x-event-type / поле eventType
     * @param oldestVersion  старейшая версия схемы, которую этот consumer
     *                       понимает (версия «до» последних изменений)
     * @param currentVersion версия схемы, которую публикуют producer'ы сейчас
     * @param eventClass     класс payload'а текущей схемы (consumer преобразует
     *                       в него payload; неизвестные старые поля Jackson
     *                       проигнорирует — FAIL_ON_UNKNOWN_PROPERTIES off)
     */
    public record Contract(String eventType, int oldestVersion,
                           int currentVersion, Class<?> eventClass) {
    }

    public static final Contract ORDER_CREATED =
            new Contract(KafkaConstants.EVENT_ORDER_CREATED, 1, 4, OrderCreatedEvent.class);
    public static final Contract ORDER_PAID =
            new Contract(KafkaConstants.EVENT_ORDER_PAID, 1, 1, OrderPaidEvent.class);
    public static final Contract ORDER_CANCELLED =
            new Contract(KafkaConstants.EVENT_ORDER_CANCELLED, 1, 1, OrderCancelledEvent.class);
    public static final Contract ORDER_FAILED =
            new Contract(KafkaConstants.EVENT_ORDER_FAILED, 1, 1, OrderFailedEvent.class);
    public static final Contract ORDER_CONFIRMED =
            new Contract(KafkaConstants.EVENT_ORDER_CONFIRMED, 1, 1, OrderConfirmedEvent.class);
    public static final Contract PAYMENT_COMPLETED =
            new Contract(KafkaConstants.EVENT_PAYMENT_COMPLETED, 1, 2, PaymentCompletedEvent.class);
    public static final Contract PAYMENT_REFUNDED =
            new Contract(KafkaConstants.EVENT_PAYMENT_REFUNDED, 1, 1, PaymentRefundedEvent.class);
    public static final Contract INVENTORY_RESERVED =
            new Contract(KafkaConstants.EVENT_INVENTORY_RESERVED, 1, 2, InventoryReservedEvent.class);
    public static final Contract INVENTORY_FAILED =
            new Contract(KafkaConstants.EVENT_INVENTORY_FAILED, 1, 3, InventoryFailedEvent.class);

    private static final Map<String, Contract> BY_TYPE = Map.ofEntries(
            Map.entry(ORDER_CREATED.eventType(), ORDER_CREATED),
            Map.entry(ORDER_PAID.eventType(), ORDER_PAID),
            Map.entry(ORDER_CANCELLED.eventType(), ORDER_CANCELLED),
            Map.entry(ORDER_FAILED.eventType(), ORDER_FAILED),
            Map.entry(ORDER_CONFIRMED.eventType(), ORDER_CONFIRMED),
            Map.entry(PAYMENT_COMPLETED.eventType(), PAYMENT_COMPLETED),
            Map.entry(PAYMENT_REFUNDED.eventType(), PAYMENT_REFUNDED),
            Map.entry(INVENTORY_RESERVED.eventType(), INVENTORY_RESERVED),
            Map.entry(INVENTORY_FAILED.eventType(), INVENTORY_FAILED));

    /** Контракт типа или null, если тип не в реестре. */
    public static Contract contractOf(String eventType) {
        return eventType == null ? null : BY_TYPE.get(eventType);
    }

    /** true, если тип в реестре контрактов. */
    public static boolean isKnown(String eventType) {
        return contractOf(eventType) != null;
    }

    /** Статус версии относительно контракта. null-версия (legacy без поля)
     *  считается старейшей поддерживаемой. */
    public static VersionStatus versionStatus(String eventType, Integer version) {
        Contract c = contractOf(eventType);
        if (c == null) {
            return VersionStatus.UNKNOWN_TYPE;
        }
        int v = version == null ? c.oldestVersion() : version;
        if (v >= c.oldestVersion() && v <= c.currentVersion()) {
            return VersionStatus.SUPPORTED;
        }
        return VersionStatus.UNSUPPORTED;
    }

    /**
     * Человекочитаемый диапазон версий для логов/DLQ,
     * напр. «OrderCreated: supported 1..3».
     */
    public static String supportedRange(String eventType) {
        Contract c = contractOf(eventType);
        return c == null
                ? eventType + ": unknown event type"
                : eventType + ": supported " + c.oldestVersion() + ".." + c.currentVersion();
    }
}

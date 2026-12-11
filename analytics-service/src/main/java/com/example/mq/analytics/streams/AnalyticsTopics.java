package com.example.mq.analytics.streams;

/**
 * Имена outgoing-топиков статистики (суффиксы; полный топик = префикс из
 * {@link com.example.mq.analytics.AnalyticsProperties#outputTopicPrefix()} + суффикс)
 * и имена state store, которые создаёт топология.
 *
 * <p>Каждый именованный store автоматически получает changelog-топик
 * {@code <store>-changelog} — он и есть «журнал состояния» для recovery
 * (см. README «Этап 16», раздел про changelog).
 */
public final class AnalyticsTopics {

    /** Статистика по товару: orderCount/paidCount/paidTotal (key = productId). */
    public static final String PRODUCT_STATS = "product.stats";

    /** Количество заказов по статусам (key = статус: CREATED/PAID/...). */
    public static final String STATUS_COUNTS = "status.counts";

    /** Суммарная оплаченная сумма (key = {@link #TOTAL_KEY}). */
    public static final String PAID_TOTAL = "paid.total";

    /** Оконные агрегаты: заказов на товар за окно (key = productId). */
    public static final String ORDER_WINDOWS = "order.windows";

    /** Late events: оригинальные события, опоздавшие относительно watermark. */
    public static final String LATE = "late";

    /** Ключ «глобальной» записи paid.total. */
    public static final String TOTAL_KEY = "TOTAL";

    // ---------- имена state store (topology) ----------

    public static final String STORE_ORDERS_WATERMARK = "orders-event-time";
    public static final String STORE_PAYMENTS_WATERMARK = "payments-event-time";
    public static final String STORE_PRODUCT_ORDER_COUNTS = "product-order-counts";
    public static final String STORE_ORDER_STATUS_COUNTS = "order-status-counts";
    public static final String STORE_PRODUCT_PAID_COUNT = "product-paid-count";
    public static final String STORE_PRODUCT_PAID_TOTAL = "product-paid-total";
    public static final String STORE_PAID_TOTAL = "paid-total";
    public static final String STORE_PRODUCT_STATS = "product-stats";
    public static final String STORE_PRODUCT_STATS_FINAL = "product-stats-final";
    public static final String STORE_ORDER_WINDOWS = "order-windows";

    /**
     * Имя changelog-топика store (KIP-217): {@code <applicationId>-<store>-changelog}.
     * По этим топикам метрика меряет «коммиты состояния с изменениями».
     */
    public static String changelogTopic(String applicationId, String storeName) {
        return applicationId + "-" + storeName + "-changelog";
    }

    private AnalyticsTopics() {
    }
}

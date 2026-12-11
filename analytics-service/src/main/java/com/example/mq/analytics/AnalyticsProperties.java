package com.example.mq.analytics;

import com.example.mq.common.KafkaConstants;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Конфигурация analytics-service (этап 16). Префикс {@code app.streams}.
 *
 * <p>Всё, что нужно Kafka Streams, — в одном месте:
 * application.id (consumer group + prefix transactional id + changelog),
 * state-dir, commit interval, guarantee, входы/выходы топологии.
 */
@ConfigurationProperties(prefix = "app.streams")
public class AnalyticsProperties {

    /**
     * Идентификатор приложения Kafka Streams. От него зависят:
     * consumer group, transactional id prefix (exactly-once), имена
     * changelog-топиков привязаны к stores, а НЕ к application.id.
     */
    private String applicationId = "analytics-streams";

    /** Bootstrap-адреса Kafka (одни для Streams и для AdminClient). */
    private String bootstrapServers = "localhost:9092";

    /**
     * Каталог state-хранилищ (RocksDB + checkpoint'ы).
     * КРИТИЧНО для сценария «recovery»: если каталог вычистить, а
     * consumer group и changelog оставить — store восстановится из changelog.
     */
    private String stateDir = "data/analytics-streams";

    /**
     * Как часто (мс) Streams коммитит состояние задач (state -> changelog,
     * offsets -> broker, транзакция вывода при EOS). Метрика commit interval
     * меряется именно по этому ритму.
     */
    private long commitIntervalMs = 3000;

    /** Число потоков обработки (тесты и учебный режим — 1: проще отлаживать). */
    private int streamThreads = 1;

    /**
     * Guarantee обработки: exactly_once_v2 (дефолт здесь — этап 13 показал
     * механику, этап 16 — применяем в «боевой» топологии), at_least_once,
     * at_most_once.
     */
    private String processingGuarantee = "exactly_once_v2";

    /** Входящий топик событий заказа. */
    private String inputOrdersTopic = KafkaConstants.ORDERS_EVENTS_TOPIC;

    /** Входящий топик событий платежа. */
    private String inputPaymentsTopic = KafkaConstants.PAYMENTS_EVENTS_TOPIC;

    /** Префикс исходящих топиков статистики (analytics.* по умолчанию). */
    private String outputTopicPrefix = "analytics.";

    /** Размер временного окна для оконных агрегатов (мс). */
    private long windowSizeMs = 60_000;

    /** Grace окна: сколько (мс) окно остаётся открытым для late-событий. */
    private long windowGraceMs = 5_000;

    /**
     * Grace для «late-проверки» (lookup-join с watermark по продукту):
     * событие опоздало, если eventTime + grace < max(событий товара).
     * Не путать с windowGrace — это разные механизмы (см. README 16.5).
     */
    private long lateGraceMs = 5_000;

    /** Полное имя исходящего топика по суффиксу (PRODUCT_STATS и т.п.). */
    public String outputTopic(String suffix) {
        return outputTopicPrefix + suffix;
    }

    public String applicationId() {
        return applicationId;
    }

    public void setApplicationId(String applicationId) {
        this.applicationId = applicationId;
    }

    public String bootstrapServers() {
        return bootstrapServers;
    }

    public void setBootstrapServers(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    public String stateDir() {
        return stateDir;
    }

    public void setStateDir(String stateDir) {
        this.stateDir = stateDir;
    }

    public long commitIntervalMs() {
        return commitIntervalMs;
    }

    public void setCommitIntervalMs(long commitIntervalMs) {
        this.commitIntervalMs = commitIntervalMs;
    }

    public int streamThreads() {
        return streamThreads;
    }

    public void setStreamThreads(int streamThreads) {
        this.streamThreads = streamThreads;
    }

    public String processingGuarantee() {
        return processingGuarantee;
    }

    public void setProcessingGuarantee(String processingGuarantee) {
        this.processingGuarantee = processingGuarantee;
    }

    public String inputOrdersTopic() {
        return inputOrdersTopic;
    }

    public void setInputOrdersTopic(String inputOrdersTopic) {
        this.inputOrdersTopic = inputOrdersTopic;
    }

    public String inputPaymentsTopic() {
        return inputPaymentsTopic;
    }

    public void setInputPaymentsTopic(String inputPaymentsTopic) {
        this.inputPaymentsTopic = inputPaymentsTopic;
    }

    public String outputTopicPrefix() {
        return outputTopicPrefix;
    }

    public void setOutputTopicPrefix(String outputTopicPrefix) {
        this.outputTopicPrefix = outputTopicPrefix;
    }

    public long windowSizeMs() {
        return windowSizeMs;
    }

    public void setWindowSizeMs(long windowSizeMs) {
        this.windowSizeMs = windowSizeMs;
    }

    public long windowGraceMs() {
        return windowGraceMs;
    }

    public void setWindowGraceMs(long windowGraceMs) {
        this.windowGraceMs = windowGraceMs;
    }

    public long lateGraceMs() {
        return lateGraceMs;
    }

    public void setLateGraceMs(long lateGraceMs) {
        this.lateGraceMs = lateGraceMs;
    }
}

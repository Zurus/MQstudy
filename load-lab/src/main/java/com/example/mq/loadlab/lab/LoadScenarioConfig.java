package com.example.mq.loadlab.lab;

/**
 * Этап 14: конфигурация одного нагрузочного сценария.
 *
 * <p>Все «кнопки», которыми управляется поведение системы:
 * <ul>
 *   <li>форма нагрузки: {@code total} событий, {@code partitions} партиций;</li>
 *   <li>потребители: {@code consumers} членов consumer group (каждый —
 *       отдельный поток KafkaConsumer с ручным коммитом);</li>
 *   <li>медленный consumer: {@code processDelayMs} (бизнес-обработка)
 *       и {@code gateway.delayMs} («шлюз думает»);</li>
 *   <li>защита зависимостей: {@code gateway.rateLimitPermits} (token bucket)
 *       и {@code gateway.breakerEnabled} (circuit breaker);</li>
 *   <li>сбой: {@code gateway.failFirstN} (первые N вызовов шлюза падают)
 *       и {@code crashAfter} (consumer «падает» после N обработанных,
 *       без коммита последней партии — redelivery).</li>
 * </ul>
 *
 * <p>Каждый сценарий — свежий топик и consumer group (уникальные имена),
 * поэтому сценарии изолированы и порядок запуска не важен.
 */
public record LoadScenarioConfig(
        String name,
        String bootstrap,
        String topic,
        int partitions,
        long total,
        String group,
        int consumers,
        int maxPollRecords,
        long processDelayMs,
        GatewayConfig gateway,
        int crashAfter,
        long lagSampleMs) {

    /** Настройки «платёжного шлюза» (зависимый сервис). */
    public record GatewayConfig(
            long delayMs,
            int failFirstN,
            boolean breakerEnabled,
            int breakerThreshold,
            long breakerOpenMs,
            double rateLimitPermits,
            int rateLimitBurst) {

        public static GatewayConfig plain() {
            return new GatewayConfig(0, 0, false, 5, 1000, 0, 0);
        }
    }

    /** Разумный дефолт max.poll.records — как у реальных consumer'ов. */
    public static final int DEFAULT_MAX_POLL_RECORDS = 50;

    public LoadScenarioConfig {
        if (maxPollRecords <= 0) {
            maxPollRecords = DEFAULT_MAX_POLL_RECORDS;
        }
        if (gateway == null) {
            gateway = GatewayConfig.plain();
        }
        if (lagSampleMs <= 0) {
            lagSampleMs = 200;
        }
    }

    public static LoadScenarioConfig base(String name, String bootstrap, String topic,
                                          int partitions, long total, int consumers) {
        return new LoadScenarioConfig(name, bootstrap, topic, partitions, total,
                name + "-group", consumers, DEFAULT_MAX_POLL_RECORDS, 0,
                GatewayConfig.plain(), 0, 200);
    }
}

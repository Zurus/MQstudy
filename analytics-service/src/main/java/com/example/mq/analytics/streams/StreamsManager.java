package com.example.mq.analytics.streams;

import com.example.mq.analytics.AnalyticsProperties;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.streams.KafkaStreams;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * ЗАГЛУШКА (ветка learn, P5c): управление жизненным циклом Kafka Streams
 * вырезано — вернётся в задаче 36 (старт/стоп/REPLAY + снимок состояния).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:analytics-service/src/main/java/com/example/mq/analytics/streams/StreamsManager.java</pre>
 *
 * <p>Было в эталоне: старт/стоп с контекстом Spring, создание топиков
 * (вход/выход/late) и REPLAY (offsets -> earliest + очистка stateDir +
 * рестарт) и снимок состояния (queryable stores) для REST API.
 *
 * <p>Replay без «смаза» статистики (эталон):
 * <ol>
 *   <li>останавливаем Streams (коммит текущих offsets);</li>
 *   <li>offsets consumer-группы на входе переводим на earliest;</li>
 *   <li>вычищаем stateDir (локальные RocksDB-хранилища);</li>
 *   <li>стартуем заново: агрегаты пересчитываются с нуля — результат
 *       тот же, что при инкрементальной обработке.</li>
 * </ol>
 * (Альтернативный сценарий — «recovery» — НЕ вычищает offsets:
 * состояние восстанавливается из changelog-топиков.)
 *
 * <p>Заглушка: приложение СТАРТУЕТ (start() — no-op с предупреждением),
 * но Streams не поднимается; операции над Streams
 * ({@link #streams}, {@link #admin}, {@link #state},
 * {@link #stateSnapshot}, {@link #replay}) —
 * UnsupportedOperationException («задача 36»).
 */
@Component
public class StreamsManager implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(StreamsManager.class);

    private final AnalyticsProperties props;
    private final AnalyticsTopology topologyFactory;
    private final StreamsMetricsState metricsState;
    private final StreamsMetrics streamsMetrics;
    private final com.fasterxml.jackson.databind.ObjectMapper json;

    public StreamsManager(AnalyticsProperties props, AnalyticsTopology topologyFactory,
                          StreamsMetricsState metricsState, StreamsMetrics streamsMetrics,
                          com.fasterxml.jackson.databind.ObjectMapper json) {
        this.props = props;
        this.topologyFactory = topologyFactory;
        this.metricsState = metricsState;
        this.streamsMetrics = streamsMetrics;
        this.json = json;
    }

    @Override
    public void start() {
        // заглушка: задача 36 — Admin + ensureTopics + topology.build +
        // KafkaStreams.start + streamsMetrics.bind/start
        log.warn("заглушка (ветка learn, P5c): Kafka Streams НЕ запускается — задача 36");
    }

    @Override
    public void stop() {
        // заглушка: Streams не поднимался — останавливать нечего
        streamsMetrics.stop();
    }

    @Override
    public boolean isRunning() {
        return false;
    }

    /** Приложение Streams (заглушка: не поднимается — задача 36). */
    public KafkaStreams streams() {
        throw new UnsupportedOperationException(
                "задача 36: Kafka Streams не запущен (старт — задача 36)");
    }

    /** application.id (нужен для имён changelog-топиков, KIP-217). */
    public String applicationId() {
        return props.applicationId();
    }

    /** AdminClient (заглушка: не создаётся — задача 36). */
    public Admin admin() {
        throw new UnsupportedOperationException(
                "задача 36: AdminClient не создан (старт — задача 36)");
    }

    /** Состояние приложения Streams (RUNNING/REBALANCING/...). */
    public String state() {
        return "STOPPED";
    }

    /**
     * Снимок состояния для /internal/analytics/stats: содержимое ключевых
     * stores (queryable stores) + размеры всех stores.
     */
    public Map<String, Object> stateSnapshot() {
        throw new UnsupportedOperationException(
                "задача 36: снимок состояния (queryable stores)");
    }

    /**
     * REPLAY: остановить Streams (коммит offsets), offsets входов ->
     * earliest, вычистить stateDir, старт заново — агрегаты
     * пересчитываются с нуля.
     */
    public void replay() {
        throw new UnsupportedOperationException(
                "задача 36: replay (offsets -> earliest, stateDir очистка, рестарт)");
    }
}

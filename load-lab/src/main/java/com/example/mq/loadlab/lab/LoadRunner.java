package com.example.mq.loadlab.lab;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * ЗАГЛУШКА (ветка learn, P5c): движок нагрузочного сценария вырезан —
 * вернётся в задаче 33.
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:load-lab/src/main/java/com/example/mq/loadlab/lab/LoadRunner.java</pre>
 *
 * <p>Было в эталоне: движок «чистого Kafka» (без Spring) — механика,
 * а не обвязка:
 *
 * <pre>
 *   producer ──(total событий)──> Kafka topic (N партиций)
 *                                     │
 *              ┌──────────────────────┼──────────────────────┐
 *          consumer-1             consumer-2             consumer-3
 *        (group member,        (group member,        (group member,
 *         ручной коммит,        ручной коммит,        ручной коммит,
 *         bounded retry)        bounded retry)        bounded retry)
 *              │
 *         GatewaySimulator (slowdown / fail ratio / breaker / limiter)
 * </pre>
 *
 * <p>Bounded retry внутри consumer'а: 4 попытки, backoff 200/400/800 мс;
 * не спасло — запись в DLQ (dead-letter queue, ручная репликация
 * с мета-заголовками). Идемпотентность — по eventId (дубль доставки
 * не создаёт дубля бизнес-эффекта). Ловим: lost/dups, peakLag/endLag,
 * perMember, e2e latency, gateway-счётчики.
 *
 * <p>Заглушка сохраняет публичный API;
 * {@link #run(LoadScenarioConfig)} — UnsupportedOperationException («задача 33»).
 */
public class LoadRunner {

    private static final Logger log = LoggerFactory.getLogger(LoadRunner.class);

    /**
     * Запустить сценарий до конца (все события обработаны или в DLQ,
     * lag = 0) и вернуть итог.
     */
    public LoadScenarioOutcome run(LoadScenarioConfig cfg) throws Exception {
        // заглушка: createTopic + produce + N consumer'ов (группа, ручной
        // коммит, bounded retry, DLQ) + GatewaySimulator + сбор итога
        log.warn("заглушка (ветка learn, P5c): load-сценарий «{}» — задача 33", cfg.name());
        throw new UnsupportedOperationException(
                "задача 33: прогон нагрузочного сценария "
                        + "(producer acks=all, " + cfg.consumers() + " consumer'ов, gateway, DLQ, offsets)");
    }
}

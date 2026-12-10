package com.example.mq.loadlab.lab;

import com.example.mq.loadlab.lab.LoadScenarioConfig.GatewayConfig;

import java.util.UUID;

/**
 * Этап 14: учебные нагрузочные сценарии. Каждый — свежий топик/группа
 * (уникальные имена через UUID), порядок запуска не важен.
 *
 * <p>Матрица сценариев (задача этапа: «1 000 / 10 000 заказов, медленный
 * payment-service, несколько consumer, несколько партиций»):
 *
 * <table border="1" summary="сценарии">
 *   <tr><th>сценарий</th><th>что проверяет</th></tr>
 *   <tr><td>{@link #baseline1000}</td><td>1 000 заказов, 3 партиции, 3 consumer:
 *       базовый throughput, lag ~0, без потерь/дублей</td></tr>
 *   <tr><td>{@link #load10000SlowConsumer}</td><td>10 000 заказов, медленный
 *       consumer (2 мс/заказ): backlog копится (peakLag &gt; 0), потом
 *       рассасывается (endLag = 0), без потерь</td></tr>
 *   <tr><td>{@link #multipleConsumersShareLoad}</td><td>3 члена группы делят
 *       3 партиции поровну: каждый обработал ровно 1/3</td></tr>
 *   <tr><td>{@link #redeliveryNoDuplicates}</td><td>consumer «падает» без
 *       коммита партии — партия доставлена повторно, но дублей-эффектов
 *       НЕТ (идемпотентность по eventId)</td></tr>
 *   <tr><td>{@link #rateLimitedGateway}</td><td>rate limiter: скорость
 *       обращений к шлюзу зажата в пределах permits/sec (лимитер реально
 *       замедлил поток)</td></tr>
 *   <tr><td>{@link #circuitBreakerProtectsGateway}</td><td>шлюз «умирает»
 *       (5 первых вызовов), breaker открывает circuit: дальнейшие вызовы
 *       fast-fail БЕЗ обращений к шлюзу; half-open-проба восстанавливает</td></tr>
 * </table>
 */
public final class LoadScenarios {

    private LoadScenarios() {
    }

    private static String uniqueTopic(String prefix) {
        return prefix + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    /** 1 000 заказов: 3 партиции, 3 consumer, быстрая обработка. */
    public static LoadScenarioConfig baseline1000(String bootstrap) {
        String topic = uniqueTopic("load-baseline");
        return new LoadScenarioConfig("baseline1000", bootstrap, topic,
                3, 1000, topic + "-group", 3,
                LoadScenarioConfig.DEFAULT_MAX_POLL_RECORDS, 0,
                GatewayConfig.plain(), 0, 200);
    }

    /**
     * 10 000 заказов, МЕДЛЕННЫЙ consumer (2 мс бизнес-обработки + 1 мс
     * «шлюза»). Producer успевает опустить весь поток раньше, чем
     * consumer его съест → backlog растёт (peakLag &gt; 0), потом
     * consumer догоняет (endLag = 0). Потерь не должно быть: брокер —
     * «амортизатор», а не место потери данных.
     */
    public static LoadScenarioConfig load10000SlowConsumer(String bootstrap) {
        String topic = uniqueTopic("load-big");
        return new LoadScenarioConfig("load10000-slow-consumer", bootstrap, topic,
                3, 10_000, topic + "-group", 3,
                LoadScenarioConfig.DEFAULT_MAX_POLL_RECORDS, 2,
                new GatewayConfig(1, 0, false, 5, 1000, 0, 0), 0, 200);
    }

    /**
     * 3 consumer'а (члена одной группы) делят 3 партиции: каждая
     * партиция — одному члену, каждый обрабатывает ровно 1/3 потока
     * (600 / 3 = 200). Масштабирование consumption = членов группы,
     * а не потоков внутри одного процесса.
     */
    public static LoadScenarioConfig multipleConsumersShareLoad(String bootstrap) {
        String topic = uniqueTopic("load-share");
        return new LoadScenarioConfig("multiple-consumers", bootstrap, topic,
                3, 600, topic + "-group", 3,
                LoadScenarioConfig.DEFAULT_MAX_POLL_RECORDS, 0,
                GatewayConfig.plain(), 0, 200);
    }

    /**
     * Consumer «падает» после 50 обработанных записей (без коммита
     * текущей партии, max.poll.records = 10 → партия из 10 красится
     * повторно). После рестарта в той же группе:
     * rawDeliveries &gt; 100 (повторная доставка, at-least-once),
     * uniqueEffects == 100 (идемпотентность по eventId — дублей-эффектов
     * нет), lost == 0.
     */
    public static LoadScenarioConfig redeliveryNoDuplicates(String bootstrap) {
        String topic = uniqueTopic("load-redelivery");
        return new LoadScenarioConfig("redelivery-no-duplicates", bootstrap, topic,
                1, 100, topic + "-group", 1,
                10, 0, GatewayConfig.plain(), 50, 150);
    }

    /**
     * Rate limiter: 1 consumer, 100 заказов, «шлюз думает» 10 мс.
     * Без лимитера поток шёл бы 100/сек; лимитер 30 permits/sec
     * (burst 5) зажимает среднюю скорость — сценарий идёт заметно
     * дольше, чем 100 × 10 мс, и limiterWait &gt; 0. Потерь нет —
     * избыток просто ждал (backpressure на зависимость).
     */
    public static LoadScenarioConfig rateLimitedGateway(String bootstrap) {
        String topic = uniqueTopic("load-rl");
        return new LoadScenarioConfig("rate-limited-gateway", bootstrap, topic,
                1, 100, topic + "-group", 1,
                LoadScenarioConfig.DEFAULT_MAX_POLL_RECORDS, 0,
                new GatewayConfig(10, 0, false, 5, 1000, 30, 5), 0, 200);
    }

    /**
     * Circuit breaker: шлюз «мёртв» для первых 5 вызовов
     * (failFirstN = 5 = breakerThreshold), потом здоров. 1 consumer,
     * 30 заказов, openDuration 1200 мс, bounded retry 3×(200/400/800).
     *
     * <p>Ожидаемая детерминированная картина (C=1 — последовательно):
     * заказ #1 сжигает 4 неудачных вызова (4 &lt; порога 5) и уходит в
     * DLQ; заказ #2 делает 5-й вызов — circuit OPEN; его retry'ы
     * fast-fail'ятся БЕЗ обращений к шлюзу (rejected &gt; 0), пока
     * cooldown не истечёт; первая попытка после cooldown — half-open-
     * проба (единственный успешный вызов к «ожившему» шлюзу), circuit
     * CLOSED, остальные 28 заказов проходят штатно.
     * Итог: gatewayCalls == 6 (5 сбоев + 1 проба), dlt == 1,
     * uniqueEffects == 29, lost == 0.
     */
    public static LoadScenarioConfig circuitBreakerProtectsGateway(String bootstrap) {
        String topic = uniqueTopic("load-cb");
        return new LoadScenarioConfig("circuit-breaker", bootstrap, topic,
                1, 30, topic + "-group", 1,
                LoadScenarioConfig.DEFAULT_MAX_POLL_RECORDS, 0,
                new GatewayConfig(0, 5, true, 5, 1200, 0, 0), 0, 200);
    }
}

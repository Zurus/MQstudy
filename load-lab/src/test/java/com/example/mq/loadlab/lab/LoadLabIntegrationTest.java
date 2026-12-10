package com.example.mq.loadlab.lab;

import com.example.mq.loadlab.lab.LoadScenarioOutcome;
import com.example.mq.loadlab.test.DockerCondition;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Этап 14: нагрузочные сценарии на реальной Kafka (Testcontainers).
 *
 * <p>Каждый сценарий — полный цикл: producer -> топик (N партиций) ->
 * consumer group (N consumer) -> «шлюз» (rate limit / breaker / сбои).
 * Проверки — на метриках сценария (см. LoadScenarioOutcome):
 *
 * <ul>
 *   <li>без потерь: uniqueEffects + dlt == produced, lost == 0;</li>
 *   <li>backlog рассосался: endLag == 0 (и, где нужно, peakLag &gt; 0 —
 *       consumer реально не успевал);</li>
 *   <li>баланс: каждый член группы обработал ~1/N;</li>
 *   <li>идемпотентность: redelivery доставляет дубли, но дублей-эффектов
 *       нет;</li>
 *   <li>защита зависимостей: limiter реально замедляет, breaker реально
 *       режет обращения к шлюзу (gatewayCalls ограничены, rejected &gt; 0).</li>
 * </ul>
 *
 * <p>Без Docker прогоняется standalone-режим (LoadLabApplication) —
 * сценарии те же, против любой живой Kafka.
 */
@Testcontainers
@EnabledIf("com.example.mq.loadlab.test.DockerCondition#isDockerAvailable")
class LoadLabIntegrationTest {

    private static final Logger log = LoggerFactory.getLogger(LoadLabIntegrationTest.class);

    @Container
    static KafkaContainer kafka =
            new KafkaContainer("apache/kafka:3.7.0");

    private static LoadRunner runner;
    private static String bootstrap;

    @BeforeAll
    static void setup() {
        runner = new LoadRunner();
        bootstrap = kafka.getBootstrapServers();
    }

    @Test
    @DisplayName("1000 заказов: 3 партиции, 3 consumer — без потерь, без дублей, lag -> 0")
    void baseline1000() throws Exception {
        LoadScenarioOutcome o = runner.run(LoadScenarios.baseline1000(bootstrap));
        log.info("\n{}", o.summary());
        assertThat(o.uniqueEffects()).as("все заказы обработаны").isEqualTo(o.produced());
        assertThat(o.dltCount()).as("сбоев не было").isZero();
        assertThat(o.lost()).as("потерь нет").isZero();
        assertThat(o.duplicatesDelivered()).as("без redelivery дублей доставки нет").isZero();
        assertThat(o.endLag()).as("backlog рассосался").isZero();
        assertThat(o.throughputPeakPerSec()).as("throughput > 0").isPositive();
        assertThat(o.e2eP99Ms()).as("e2e latency измерена").isGreaterThanOrEqualTo(0);
    }

    @Test
    @DisplayName("10000 заказов, медленный consumer: backlog копится (peakLag > 0) и рассасывается")
    void load10000SlowConsumer() throws Exception {
        LoadScenarioOutcome o = runner.run(LoadScenarios.load10000SlowConsumer(bootstrap));
        log.info("\n{}", o.summary());
        assertThat(o.uniqueEffects()).as("все заказы обработаны").isEqualTo(o.produced());
        assertThat(o.dltCount()).isZero();
        assertThat(o.lost()).as("медленный consumer не теряет сообщения").isZero();
        assertThat(o.endLag()).as("consumer догнал").isZero();
        assertThat(o.peakLag()).as("backlog копился, пока consumer не успевал")
                .isGreaterThan(o.produced() / 2);
        assertThat(o.durationMs()).as("медленная обработка видна по длительности")
                .isGreaterThan(2000);
    }

    @Test
    @DisplayName("3 consumer'а делят 3 партиции: каждый обработал ровно 1/3 (по 200)")
    void multipleConsumersShareLoad() throws Exception {
        LoadScenarioOutcome o = runner.run(LoadScenarios.multipleConsumersShareLoad(bootstrap));
        log.info("\n{}", o.summary());
        assertThat(o.perMember()).as("все 3 члена группы работали").hasSize(3);
        o.perMember().values().forEach(c ->
                assertThat(c).as("равномерное распределение").isEqualTo(200L));
        assertThat(o.uniqueEffects()).isEqualTo(o.produced());
        assertThat(o.lost()).isZero();
        assertThat(o.endLag()).isZero();
    }

    @Test
    @DisplayName("crash без коммита: партия доставлена повторно, дублей-эффектов НЕТ")
    void redeliveryNoDuplicates() throws Exception {
        LoadScenarioOutcome o = runner.run(LoadScenarios.redeliveryNoDuplicates(bootstrap));
        log.info("\n{}", o.summary());
        assertThat(o.rawDeliveries()).as("at-least-once: есть повторная доставка")
                .isGreaterThan(o.produced());
        assertThat(o.uniqueEffects()).as("идемпотентность: эффектов ровно по числу заказов")
                .isEqualTo(o.produced());
        assertThat(o.duplicatesDelivered()).as("дубли доставки были...").isPositive();
        assertThat(o.lost()).as("...и ни одного заказа не потеряно").isZero();
        assertThat(o.endLag()).isZero();
    }

    @Test
    @DisplayName("rate limiter: скорость обращений к шлюзу зажата в пределах лимита")
    void rateLimitedGateway() throws Exception {
        LoadScenarioOutcome o = runner.run(LoadScenarios.rateLimitedGateway(bootstrap));
        log.info("\n{}", o.summary());
        // 100 заказов, шлюз 10 мс: без лимитера это было бы ~1 с работы.
        // Лимитер 30 permits/sec (burst 5) растягивает поток до ~3 с.
        assertThat(o.uniqueEffects()).isEqualTo(o.produced());
        assertThat(o.lost()).isZero();
        assertThat(o.limiterWaitMs()).as("consumer ждал токены лимитера").isGreaterThan(1000);
        assertThat(o.durationMs()).as("поток реально замедлен лимитером")
                .isGreaterThan(2500);
        // пиковый throughput consumer'а не взлетает выше лимита многократно:
        // (лимит 30/s + burst 5 + погрешность измерения по сек-бакетам)
        assertThat(o.throughputPeakPerSec()).isLessThanOrEqualTo(60);
    }

    @Test
    @DisplayName("circuit breaker: шлюз «умирает» — обращения резануты (fast-fail), потом восстановление")
    void circuitBreakerProtectsGateway() throws Exception {
        LoadScenarioOutcome o = runner.run(LoadScenarios.circuitBreakerProtectsGateway(bootstrap));
        log.info("\n{}", o.summary());
        // 30 заказов: #1 сгорел в retry'ах (5 сбоев шлюза), #2..#N fast-fail'ились,
        // пока cooldown не открыл half-open-пробу — она прошла, circuit CLOSED.
        assertThat(o.maxBreakerState()).as("circuit был OPEN")
                .isEqualTo(com.example.mq.common.resilience.CircuitBreaker.State.OPEN);
        assertThat(o.breakerRejected()).as("fail-fast: вызовы отклонены без шлюза").isPositive();
        assertThat(o.gatewayCalls()).as("шлюз реально защищен: вызовы ограничены")
                .isLessThan(15);
        assertThat(o.dltCount()).as("один заказ ушёл в DLQ (retry исчерпан до cooldown)")
                .isEqualTo(1);
        assertThat(o.uniqueEffects()).isEqualTo(o.produced() - 1);
        assertThat(o.lost()).isZero();
        assertThat(o.endLag()).isZero();
    }
}

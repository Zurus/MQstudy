package com.example.mq.tasks;

import com.example.mq.common.resilience.CircuitBreaker;
import com.example.mq.loadlab.lab.LoadRunner;
import com.example.mq.loadlab.lab.LoadScenarioOutcome;
import com.example.mq.loadlab.lab.LoadScenarios;
import com.example.mq.tasks.test.TaskContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Задача 33: Load (docs/learning-map.md, P11) — нагрузочные сценарии
 * (load-lab): «поток быстрее обработчика» (backlog) + «много» + защита
 * зависимостей (rate limiter / circuit breaker).
 *
 * <p>Сценарии (LoadScenarios, свежий топик/группа на каждый):
 * <ol>
 *   <li><b>baseline1000</b>: 1000 заказов (3 партиции, 3 consumer'а) —
 *       lost=0, dups=0, dlt=0, endLag=0 (backlog рассосался — drain),
 *       throughput &gt; 0;</li>
 *   <li><b>redeliveryNoDuplicates</b>: crash consumer'а перед коммитом
 *       батча — redelivery (rawDeliveries &gt; N), но uniqueEffects == N
 *       (идемпотентность по eventId — дублей-эффектов нет);</li>
 *   <li><b>multipleConsumersShareLoad</b>: 3 члена группы делят
 *       3 партиции — каждый обработал ровно 1/3 (600/3 = 200);</li>
 *   <li><b>rateLimitedGateway</b> (опционально): limiter реально
 *       замедляет (limiterWait &gt; 0, throughput зажат);</li>
 *   <li><b>circuitBreakerProtectsGateway</b> (опционально): breaker
 *       OPEN -> fast-fail (rejected &gt; 0), шлюз защищён (вызовы
 *       ограничены), потери нет (dlt+effects = produced, lost=0).</li>
 * </ol>
 *
 * <p>Инвариант всех «здоровых» сценариев: uniqueEffects + dlt == produced
 * и lost == 0.
 *
 * <p>Эталон: git show reference/v1.0:load-lab/src/test/java/com/example/mq/loadlab/lab/LoadLabIntegrationTest.java
 */
@Disabled("Задача 33 Load: включите после выполнения (снять @Disabled — см. docs/learning-prompts.md)")
@Tag("task33")
@EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")
class Task33Test {

    private static final Logger log = LoggerFactory.getLogger(Task33Test.class);

    @AfterAll
    static void tearDown() {
        TaskContainers.close();
    }

    @Test
    void baseline1000_noLoss_noDuplicates_lagDrainedToZero() throws Exception {
        LoadScenarioOutcome o = new LoadRunner().run(
                LoadScenarios.baseline1000(bootstrap()));
        log.info("\n{}", o.summary());

        assertThat(o.uniqueEffects())
                .as("все заказы обработаны (инвариант: uniqueEffects + dlt == produced)")
                .isEqualTo(o.produced());
        assertThat(o.dltCount()).as("сбоев не было").isZero();
        assertThat(o.lost()).as("потерь нет").isZero();
        assertThat(o.duplicatesDelivered()).as("без redelivery дублей доставки нет").isZero();
        assertThat(o.endLag()).as("backlog рассосался (drain до 0)").isZero();
        assertThat(o.throughputPeakPerSec()).as("throughput > 0").isPositive();
        assertThat(o.e2eP99Ms()).as("e2e latency измерена").isGreaterThanOrEqualTo(0);
    }

    @Test
    void redeliveryNoDuplicates_crashBeforeCommit_retriesWithoutDoubleEffects() throws Exception {
        LoadScenarioOutcome o = new LoadRunner().run(
                LoadScenarios.redeliveryNoDuplicates(bootstrap()));
        log.info("\n{}", o.summary());

        assertThat(o.rawDeliveries())
                .as("at-least-once: партия без коммита доставлена повторно")
                .isGreaterThan(o.produced());
        assertThat(o.duplicatesDelivered()).as("дубли доставки были...").isPositive();
        assertThat(o.uniqueEffects())
                .as("...но идемпотентность (eventId): эффектов ровно по числу заказов")
                .isEqualTo(o.produced());
        assertThat(o.lost()).as("ни одного заказа не потеряно").isZero();
        assertThat(o.endLag()).isZero();
    }

    @Test
    void multipleConsumersShareLoad_eachMemberProcessesOneThird() throws Exception {
        LoadScenarioOutcome o = new LoadRunner().run(
                LoadScenarios.multipleConsumersShareLoad(bootstrap()));
        log.info("\n{}", o.summary());

        assertThat(o.perMember()).as("все 3 члена группы работали").hasSize(3);
        o.perMember().values().forEach(c ->
                assertThat(c).as("равномерное распределение: 600/3 = 200").isEqualTo(200L));
        assertThat(o.uniqueEffects()).isEqualTo(o.produced());
        assertThat(o.lost()).isZero();
        assertThat(o.endLag()).isZero();
    }

    @Test
    void rateLimitedGateway_limiterSlowsStreamNoLoss() throws Exception {
        LoadScenarioOutcome o = new LoadRunner().run(
                LoadScenarios.rateLimitedGateway(bootstrap()));
        log.info("\n{}", o.summary());

        assertThat(o.uniqueEffects()).isEqualTo(o.produced());
        assertThat(o.lost()).isZero();
        assertThat(o.limiterWaitMs())
                .as("consumer ждал токены лимитера (backpressure на зависимость)")
                .isGreaterThan(1000);
        // пиковый throughput не взлетает выше лимита многократно
        // (лимит 30/s + burst 5 + погрешность измерения по сек-бакетам)
        assertThat(o.throughputPeakPerSec()).isLessThanOrEqualTo(60);
    }

    @Test
    void circuitBreakerProtectsGateway_fastFailThenRecovery() throws Exception {
        LoadScenarioOutcome o = new LoadRunner().run(
                LoadScenarios.circuitBreakerProtectsGateway(bootstrap()));
        log.info("\n{}", o.summary());

        assertThat(o.maxBreakerState())
                .as("circuit был OPEN (порог сбоев шлюза)").isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(o.breakerRejected())
                .as("fail-fast: вызовы отклонены без обращения к шлюзу").isPositive();
        assertThat(o.gatewayCalls())
                .as("шлюз реально защищён: вызовы ограничены").isLessThan(15);
        assertThat(o.dltCount()).as("один заказ ушёл в DLQ (retry исчерпан до cooldown)")
                .isEqualTo(1);
        assertThat(o.uniqueEffects()).isEqualTo(o.produced() - 1);
        assertThat(o.lost()).isZero();
        assertThat(o.endLag()).isZero();
    }

    private static String bootstrap() {
        return TaskContainers.kafka().bootstrapServers();
    }
}

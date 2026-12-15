package com.example.mq.tasks.test;

import org.awaitility.Awaitility;

import java.time.Duration;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Упрощённый Awaitility-ожидание с ОПИСАНИЕМ условия.
 *
 * <p>В стандартном Awaitility у {@code until(callable, ...)} нет
 * String-описания — без {@link Wait} таймаут падает без подсказки.
 * Здесь: {@code ConditionTimeoutException} несёт текст описания
 * (с фактическим состоянием), что важно для наводящих сообщений
 * учебных тестов.
 */
public final class Wait {

    private Wait() {
    }

    /**
     * Ждать, пока {@code condition} станет true.
     *
     * @param atMost      общий лимит ожидания;
     * @param poll        интервал опроса;
     * @param condition   условие;
     * @param description наводящий текст (показывается в таймаут-исключении);
     * @param args        аргументы для {@code %s} в описании (AssertJ-шаблон).
     */
    public static void untilTrue(Duration atMost, Duration poll,
                                 BooleanSupplier condition, String description,
                                 Object... args) {
        Awaitility.await()
                .atMost(atMost)
                .pollInterval(poll)
                .untilAsserted(() ->
                        assertThat(condition.getAsBoolean())
                                .as(description, args)
                                .isTrue());
    }
}

package com.example.mq.analytics.streams;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Юнит-тест правила late-проверки (этап 16) — без Kafka, чистая логика:
 * {@code late = eventTime + grace < watermark}.
 */
class LateCheckTest {

    private static final long GRACE_MS = 5_000;
    private static final long WM = 1_000_000L;

    @Test
    @DisplayName("Первое событие (watermark пуст) — никогда не late")
    void firstEventIsNeverLate() {
        assertThat(LateCheck.isLate(123L, null, GRACE_MS)).isFalse();
    }

    @Test
    @DisplayName("Свежайшее событие (eventTime == watermark) — не late")
    void freshestEventIsNotLate() {
        assertThat(LateCheck.isLate(WM, WM, GRACE_MS)).isFalse();
    }

    @Test
    @DisplayName("Событие в пределах grace — не late (граница инклюзивная)")
    void withinGraceIsNotLate() {
        // eventTime + grace == watermark — НЕ late (строгое < в правиле)
        assertThat(LateCheck.isLate(WM - GRACE_MS, WM, GRACE_MS)).isFalse();
        assertThat(LateCheck.isLate(WM - GRACE_MS / 2, WM, GRACE_MS)).isFalse();
    }

    @Test
    @DisplayName("Событие старше grace — late")
    void beyondGraceIsLate() {
        assertThat(LateCheck.isLate(WM - GRACE_MS - 1, WM, GRACE_MS)).isTrue();
        assertThat(LateCheck.isLate(0L, WM, GRACE_MS)).isTrue();
    }

    @Test
    @DisplayName("Grace = 0: опаздывает даже на 1 мс")
    void zeroGrace() {
        assertThat(LateCheck.isLate(WM - 1, WM, 0)).isTrue();
        assertThat(LateCheck.isLate(WM, WM, 0)).isFalse();
    }

    @Test
    @DisplayName("Событие из «будущего» (eventTime > watermark) — не late")
    void futureEventIsNotLate() {
        assertThat(LateCheck.isLate(WM + 60_000L, WM, GRACE_MS)).isFalse();
    }
}

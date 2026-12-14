package com.example.mq.connectlab.lab;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * ЗАГЛУШКА (ветка learn, P5c): сценарии Kafka Connect вырезаны —
 * вернутся в задаче 38.
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:connect-lab/src/main/java/com/example/mq/connectlab/lab/ConnectScenarios.java</pre>
 *
 * <p>Было в эталоне: 9 шагов (Testcontainers: Kafka c 2 listener'ами +
 * Postgres + Connect worker) — тот же набор, что standalone в compose:
 *
 * <ol>
 *   <li>[0] clean slate: темы/коннекторы/таблицы — в чистое состояние;</li>
 *   <li>[1] worker и plugins: REST /, /plugins (file, jdbc, transforms);</li>
 *   <li>[2] file source → тема: 10 записей ({@code {schema,data}}),
 *       append +5 → +5 (offsets-файл помнит место);</li>
 *   <li>[3] JDBC sink тема → Postgres: 20 записей → 20 строк
 *       (upsert по key, DDL из схемы — SQL-проверка);</li>
 *   <li>[4] offsets reset + reprocess: 20 строк, а не 40
 *       (effectively-once через upsert);</li>
 *   <li>[5] poison (битая запись), errors.tolerance=none → task FAILED,
 *       очередь встаёт (lag);</li>
 *   <li>[6] errors.tolerance=all + connect.dlq → поток идёт,
 *       poison в DLQ (connect-error-*);</li>
 *   <li>[7] pause → lag=10, resume → +10 строк без потерь/дублей;</li>
 *   <li>[8] метрики и lag (task-state, lag, ошибки).</li>
 * </ol>
 *
 * <p>Заглушка сохраняет каркас (класс, конструктор, имена шагов);
 * каждый шаг — UnsupportedOperationException («задача 38»),
 * {@link #close} — no-op.
 */
public class ConnectScenarios implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ConnectScenarios.class);

    private final ConnectContext ctx;
    private final ConnectRestClient rest;

    public ConnectScenarios(ConnectContext ctx, ConnectRestClient rest) {
        this.ctx = ctx;
        this.rest = rest;
    }

    /** [0] Чистое состояние: темы/коннекторы/таблицы — в ноль. */
    public void step00CleanSlate() {
        throw new UnsupportedOperationException("задача 38: шаг [0] clean slate");
    }

    /** [1] Worker: статус, список plugins (file, jdbc, transforms). */
    public void step01WorkerAndPlugins() {
        throw new UnsupportedOperationException("задача 38: шаг [1] worker и plugins");
    }

    /** [2] file source → тема: 10 записей, append +5 → +5 (offsets). */
    public void step02FileSourceToTopic() throws Exception {
        throw new UnsupportedOperationException("задача 38: шаг [2] file source -> тема");
    }

    /** [3] JDBC sink тема → Postgres: 20 записей → 20 строк (upsert, DDL). */
    public void step03JdbcSinkToPostgres() throws Exception {
        throw new UnsupportedOperationException("задача 38: шаг [3] JDBC sink -> Postgres");
    }

    /** [4] Offsets reset + reprocess: 20 строк, а не 40 (upsert). */
    public void step04ResetOffsetsUpsert() throws Exception {
        throw new UnsupportedOperationException("задача 38: шаг [4] offsets reset + upsert");
    }

    /** [5] Poison, errors.tolerance=none: task FAILED, очередь встаёт. */
    public void step05PoisonFreezesTask() throws Exception {
        throw new UnsupportedOperationException("задача 38: шаг [5] poison freeze (tolerance=none)");
    }

    /** [6] tolerance=all + connect.dlq: поток идёт, poison в DLQ. */
    public void step06DlqRescuesStream() throws Exception {
        throw new UnsupportedOperationException("задача 38: шаг [6] poison -> DLQ (tolerance=all)");
    }

    /** [7] pause → lag=10, resume → +10 строк без потерь/дублей. */
    public void step07PauseResumeNoLoss() throws Exception {
        throw new UnsupportedOperationException("задача 38: шаг [7] pause/resume без потерь");
    }

    /** [8] Метрики и lag (task-state, lag, ошибки). */
    public void step08MetricsAndLag() {
        throw new UnsupportedOperationException("задача 38: шаг [8] метрики и lag");
    }

    @Override
    public void close() {
        // заглушка: ресурсов не создавалось (задача 38)
    }
}

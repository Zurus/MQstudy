package com.example.mq.connectlab.lab;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/**
 * Этап 17: сценарии Kafka Connect (ядро — одинаково для standalone и IT).
 *
 * <p>Принцип проверки: REST API worker'а используется ТОЛЬКО для управления
 * (создать/пауза/статус), а «правда» проверяется независимо:
 * <ul>
 *   <li>Kafka — темы (что доставлено), consumer group sink'а (offsets/lag),</li>
 *   <li>Postgres — прямые SQL-запросы к sink-таблицам.</li>
 * </ul>
 *
 * <p>Сквозная история:
 * <pre>
 *   [1] worker и плагины (file, jdbc)
 *   [2] source: file → topic (+ offsets file-коннектора: append, не re-read)
 *   [3] sink: topic → Postgres (20 строк, upsert по key)
 *   [4] at-least-once + idempotent upsert = effectively-once:
 *       offsets sink-группы сбросить в 0 → reprocess → строк НЕ стало больше
 *   [5] poison-запись (tolerance=none, default) → task FAILED,
 *       поток ЗАМЕР: следующая нормальная запись не доставляется
 *   [6] тот же сценарий с errors.tolerance=all + DLQ:
 *       поток идёт дальше, poison в DLQ-топике, обычные записи дошли
 *   [7] pause/resume: 10 записей в «запасе», после resume — все, без дублей
 *   [8] метрики worker'а + внутренние топики Connect (offsets/status) + lag=0
 * </pre>
 */
public class ConnectScenarios implements AutoCloseable {

    private static final int PARTITIONS = 3;
    private static final int SINK_ROWS = 20;

    private final ConnectContext ctx;
    private final ConnectRestClient rest;
    private final Admin admin;
    private final KafkaProducer<String, String> producer;

    public ConnectScenarios(ConnectContext ctx, ConnectRestClient rest) {
        this.ctx = ctx;
        this.rest = rest;
        Properties ap = new Properties();
        ap.put(org.apache.kafka.clients.admin.AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                ctx.clientBootstrap());
        this.admin = Admin.create(ap);
        Properties pp = new Properties();
        pp.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, ctx.clientBootstrap());
        pp.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pp.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        this.producer = new KafkaProducer<>(pp);
    }

    // ==================== [0] чистый старт ====================

    /**
     * Детерминированный перезапуск: старые коннекторы/топики/группы/таблицы/файл
     * уходят — сценарии всегда видят «нулевое» состояние.
     */
    public void step00CleanSlate() {
        for (String name : List.of(ConnectConstants.JDBC_SINK_NAME,
                ConnectConstants.JDBC_SINK_DLQ_NAME, ConnectConstants.FILE_SOURCE_NAME)) {
            rest.deleteConnector(name);
        }
        try {
            // Только data-топики: внутренние connect-offsets/configs/status НЕ
            // трогаем (worker'у безопаснее пересоздавать их самому, чем терять
            // под работающим consumer'ом). Старый file-offset всё равно не
            // помешает: FileStreamSource при «усечённом» файле сбрасывает позицию в 0.
            admin.deleteTopics(List.of(ConnectConstants.SOURCE_TOPIC, ConnectConstants.SINK_TOPIC,
                    ConnectConstants.DLQ_TOPIC))
                    .all().get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            // первый запуск: топиков ещё нет — это нормально
        }
        for (String group : List.of(ConnectConstants.JDBC_SINK_NAME,
                ConnectConstants.JDBC_SINK_DLQ_NAME, "mq-connect")) {
            try {
                admin.deleteConsumerGroups(List.of(group)).all().get(30, TimeUnit.SECONDS);
            } catch (Exception e) {
                // GROUP_NOT_FOUND на первом запуске — нормально
            }
        }
        jdbcExecute("DROP TABLE IF EXISTS " + ConnectConstants.SINK_TABLE);
        jdbcExecute("DROP TABLE IF EXISTS " + ConnectConstants.SINK_TABLE_DLQ);
        try {
            java.nio.file.Files.deleteIfExists(ctx.fileDir().resolve(ConnectConstants.SOURCE_FILE));
        } catch (Exception ignore) {
            // файла нет — и так чисто
        }
        System.out.println("    [0] чистый старт: коннекторы/топики/группы/таблицы/файл удалены");
    }

    // ==================== [1] worker и плагины ====================

    public void step01WorkerAndPlugins() {
        JsonNode info = rest.workerInfo();
        System.out.println("    [1] worker: version=" + info.path("version").asText()
                + " commit=" + info.path("commit").asText());
        List<String> plugins = rest.pluginClasses();
        assertTrue(plugins.stream().anyMatch(p -> p.endsWith("FileStreamSourceConnector")),
                "FileStreamSourceConnector не найден среди плагинов: " + plugins
                        + "\n   (проверьте, что plugin.path указывает на connect/ стандартного дистрибутива)");
        assertTrue(plugins.stream().anyMatch(p -> p.endsWith("JdbcSinkConnector")),
                "JdbcSinkConnector не найден среди плагинов: " + plugins);
        System.out.println("    [1] плагины: file + jdbc есть (" + plugins.size() + " классов всего)");
    }

    // ==================== [2] source: file → topic ====================

    public void step02FileSourceToTopic() throws Exception {
        ensureTopic(ConnectConstants.SOURCE_TOPIC);
        var file = ctx.fileDir().resolve(ConnectConstants.SOURCE_FILE);
        writeLines(file, 10);

        rest.createConnectorIfAbsent(ConnectConstants.FILE_SOURCE_NAME, cfg(
                "connector.class", "org.apache.kafka.connect.file.FileStreamSourceConnector",
                "tasks.max", "1",
                "file", ConnectConstants.CONNECT_DATA_DIR + "/" + ConnectConstants.SOURCE_FILE,
                "topic", ConnectConstants.SOURCE_TOPIC));
        rest.waitForRunning(ConnectConstants.FILE_SOURCE_NAME, Duration.ofSeconds(60));

        // 10 строк файла = 10 записей в топике
        waitFor("в топике 10 записей из файла",
                () -> topicCount(ConnectConstants.SOURCE_TOPIC) == 10, Duration.ofSeconds(60));

        // Формат: Connect-диалект {"schema":{...},"data":"line-N"} — НЕ наш envelope
        List<ConsumerRecord<String, String>> recs = consumeAll(ConnectConstants.SOURCE_TOPIC);
        assertTrue(recs.size() == 10, "ожидалось 10 записей, а " + recs.size());
        for (ConsumerRecord<String, String> r : recs) {
            JsonNode v = ctx.json().readTree(r.value());
            assertTrue(v.has("schema") && v.has("data"),
                    "запись source-коннектора не в Connect-формате {schema,data}: " + r.value());
            assertTrue(v.path("data").asText().startsWith("line-"),
                    "неожиданное содержимое строки: " + v.path("data").asText());
        }
        System.out.println("    [2] file → topic: 10 строк = 10 записей, формат {schema,data}");

        // Append 5 строк: коннектор ПОМНИТ file-offset (в connect-offsets) —
        // читает только новые, а не весь файл заново
        appendLines(file, 5);
        waitFor("в топике 15 записей (append, не re-read)",
                () -> topicCount(ConnectConstants.SOURCE_TOPIC) == 15, Duration.ofSeconds(60));
        System.out.println("    [2] append +5 → всего 15 (не 25: file-offset запомнен в "
                + ConnectConstants.OFFSETS_TOPIC + ")");
    }

    // ==================== [3] sink: topic → Postgres ====================

    public void step03JdbcSinkToPostgres() throws Exception {
        ensureTopic(ConnectConstants.SINK_TOPIC);
        for (int i = 1; i <= SINK_ROWS; i++) {
            send(new ProducerRecord<>(ConnectConstants.SINK_TOPIC, "id-" + i,
                    connectValue(i, "item-" + i, 10.5 * i)));
        }

        rest.createConnectorIfAbsent(ConnectConstants.JDBC_SINK_NAME, cfg(
                "connector.class", "org.apache.kafka.connect.jdbc.JdbcSinkConnector",
                "tasks.max", "1",
                "topics", ConnectConstants.SINK_TOPIC,
                "connection.url", ctx.connectorJdbcUrl(),
                "connection.user", ctx.jdbcUser(),
                "connection.password", ctx.jdbcPassword(),
                "table.name", ConnectConstants.SINK_TABLE,
                // schema в записи → DDL из полей struct'а; upsert по key записи
                "auto.create", "true",
                "auto.evolve", "true",
                "insert.mode", "upsert",
                "pk.mode", "record_key",
                "offset.flush.interval.ms", "1000"));
        rest.waitForRunning(ConnectConstants.JDBC_SINK_NAME, Duration.ofSeconds(60));

        waitFor("в таблице " + SINK_ROWS + " строк",
                () -> jdbcCount(ConnectConstants.SINK_TABLE) == SINK_ROWS, Duration.ofSeconds(90));
        System.out.println("    [3] sink: " + SINK_ROWS + " записей → " + SINK_ROWS
                + " строк в Postgres (таблица создана по schema из записи)");
        jdbc("SELECT column_name, data_type FROM information_schema.columns"
                        + " WHERE table_name = '" + ConnectConstants.SINK_TABLE + "'"
                        + " ORDER BY ordinal_position")
                .forEach(row -> System.out.println("        колонка: " + row.get("column_name")
                        + " :: " + row.get("data_type")));
    }

    // ==================== [4] effectively-once: reset + upsert ====================

    public void step04ResetOffsetsUpsert() throws Exception {
        assertTrue(jdbcCount(ConnectConstants.SINK_TABLE) == SINK_ROWS,
                "перед reset строк должно быть " + SINK_ROWS);

        // Пауза: иначе task может сразу пере-commitнуть offsets и «спики» не увидеть
        rest.pause(ConnectConstants.JDBC_SINK_NAME);
        waitFor("task в PAUSED",
                () -> "PAUSED".equals(rest.taskState(ConnectConstants.JDBC_SINK_NAME)),
                Duration.ofSeconds(30));

        // КIP-106: committed offsets sink-группы → 0 (та же механика, что и
        // replay в analytics-service, только руками через Admin API)
        resetGroupOffsetsTo(ConnectConstants.JDBC_SINK_NAME, ConnectConstants.SINK_TOPIC, 0L);
        long backlog = lag(ConnectConstants.JDBC_SINK_NAME, ConnectConstants.SINK_TOPIC);
        assertTrue(backlog >= SINK_ROWS,
                "после reset в 0 backlog должен быть >= " + SINK_ROWS + ", а " + backlog);
        System.out.println("    [4] offsets sink-группы сброшены в 0: backlog = " + backlog
                + " (task начнёт читать с НАЧАЛА топика)");

        // Reprocess: каждая запись придёт ещё раз. upsert по key → строки
        // ПЕРЕЗАПИСЫВАЮТСЯ, не дублируются: at-least-once доставка +
        // идемпотентный sink = effectively-once эффект.
        rest.resume(ConnectConstants.JDBC_SINK_NAME);
        rest.waitForRunning(ConnectConstants.JDBC_SINK_NAME, Duration.ofSeconds(60));
        waitFor("backlog рассосался (lag=0)",
                () -> lag(ConnectConstants.JDBC_SINK_NAME, ConnectConstants.SINK_TOPIC) == 0,
                Duration.ofSeconds(90));
        long rows = jdbcCount(ConnectConstants.SINK_TABLE);
        assertTrue(rows == SINK_ROWS,
                "после reprocess строк должно остаться " + SINK_ROWS + " (upsert), а " + rows);
        System.out.println("    [4] reprocess с начала: строк по-прежнему " + rows
                + " (не " + (2 * SINK_ROWS) + "): at-least-once + idempotent upsert = effectively-once");
    }

    // ==================== [5] poison → task FAILED ====================

    public void step05PoisonFreezesTask() throws Exception {
        // Битая запись: не JSON вовсе (converter не может десериализовать).
        // Нормальная запись ПОСЛЕ неё — с ТЕМ ЖЕ key (та же партиция, порядок
        // гарантирован): task должен умереть на poison, не прочитав following.
        send(new ProducerRecord<>(ConnectConstants.SINK_TOPIC, "bad-1", "this is not json"));
        send(new ProducerRecord<>(ConnectConstants.SINK_TOPIC, "bad-1",
                connectValue(21, "after-1", 220.5)));

        // errors.tolerance не задан → default none: ошибка роняет task
        rest.waitForFailed(ConnectConstants.JDBC_SINK_NAME, Duration.ofSeconds(60));
        System.out.println("    [5] poison-запись: task = FAILED (tolerance=none, default)");

        // Поток замер: after-1 (нормальная!) не доставлена — её партиция
        // стоит на poison-записи
        long rows = jdbcCount(ConnectConstants.SINK_TABLE);
        assertTrue(rows == SINK_ROWS,
                "after-1 не должна быть в таблице (поток замер), а строк " + rows);
        long backlog = lag(ConnectConstants.JDBC_SINK_NAME, ConnectConstants.SINK_TOPIC);
        assertTrue(backlog >= 2, "backlog должен быть >= 2 (bad + after), а " + backlog);
        System.out.println("    [5] нормальная запись after-1 ЗАМЕРЛА в топике (lag = " + backlog
                + "): без обработки ошибок одна битая запись останавливает поток");
    }

    // ==================== [6] DLQ: поток идёт дальше ====================

    public void step06DlqRescuesStream() throws Exception {
        // Тот же topic/table, но теперь с error-обработкой
        rest.deleteConnector(ConnectConstants.JDBC_SINK_NAME);
        rest.createConnectorIfAbsent(ConnectConstants.JDBC_SINK_DLQ_NAME, cfg(
                "connector.class", "org.apache.kafka.connect.jdbc.JdbcSinkConnector",
                "tasks.max", "1",
                "topics", ConnectConstants.SINK_TOPIC,
                "connection.url", ctx.connectorJdbcUrl(),
                "connection.user", ctx.jdbcUser(),
                "connection.password", ctx.jdbcPassword(),
                "table.name", ConnectConstants.SINK_TABLE,
                "auto.create", "true",
                "auto.evolve", "true",
                "insert.mode", "upsert",
                "pk.mode", "record_key",
                "offset.flush.interval.ms", "1000",
                // --- error handling ---
                "errors.tolerance", "all",
                "errors.deadletterqueue.topic.name", ConnectConstants.DLQ_TOPIC,
                "errors.deadletterqueue.context.headers.enable", "true",
                "errors.log.enable", "true",
                "errors.retry.delay.max.ms", "500"));
        rest.waitForRunning(ConnectConstants.JDBC_SINK_DLQ_NAME, Duration.ofSeconds(60));

        // Новая группа коннектора читает с earliest: reprocess всего топика.
        // Обычные записи — upsert (строк не прибавится), poison → DLQ
        waitFor("after-1 доставлена (строк " + (SINK_ROWS + 1) + ")",
                () -> jdbcCount(ConnectConstants.SINK_TABLE) == SINK_ROWS + 1,
                Duration.ofSeconds(90));
        waitFor("poison-запись в DLQ-топике",
                () -> topicCount(ConnectConstants.DLQ_TOPIC) >= 1, Duration.ofSeconds(60));

        ConsumerRecord<String, String> dlq = consumeAll(ConnectConstants.DLQ_TOPIC).get(0);
        boolean hasErrorHeader = false;
        for (org.apache.kafka.common.header.Header h
                : dlq.headers().headers("connect-error-class")) {
            hasErrorHeader = true;
            break;
        }
        assertTrue(hasErrorHeader, "в DLQ-записи нет заголовка connect-error-class");
        assertTrue("this is not json".equals(dlq.value()),
                "значение в DLQ должно быть оригинальной битой записью, а: " + dlq.value());
        System.out.println("    [6] poison → DLQ (key=" + dlq.key()
                + ", заголовки connect-error-*); оригинальное значение сохранено");

        waitFor("поток жив (lag=0)",
                () -> lag(ConnectConstants.JDBC_SINK_DLQ_NAME, ConnectConstants.SINK_TOPIC) == 0,
                Duration.ofSeconds(60));
        long rows = jdbcCount(ConnectConstants.SINK_TABLE);
        assertTrue(rows == SINK_ROWS + 1,
                "обычных строк " + (SINK_ROWS + 1) + " (poison не в таблице), а " + rows);
        System.out.println("    [6] после poison поток ИДЁТ: after-1 в таблице, lag=0");
    }

    // ==================== [7] pause/resume: без потерь ====================

    public void step07PauseResumeNoLoss() throws Exception {
        rest.pause(ConnectConstants.JDBC_SINK_DLQ_NAME);
        waitFor("task в PAUSED",
                () -> "PAUSED".equals(rest.taskState(ConnectConstants.JDBC_SINK_DLQ_NAME)),
                Duration.ofSeconds(30));

        // 10 записей «в запасе»: consumer не читает, offsets не двигаются
        for (int i = 1; i <= 10; i++) {
            send(new ProducerRecord<>(ConnectConstants.SINK_TOPIC, "id-20" + i,
                    connectValue(200 + i, "batch-" + i, 5.0 * i)));
        }
        waitFor("backlog = 10 (task в паузе)",
                () -> lag(ConnectConstants.JDBC_SINK_DLQ_NAME, ConnectConstants.SINK_TOPIC) == 10,
                Duration.ofSeconds(30));
        System.out.println("    [7] task в паузе: 10 записей копятся в топике (lag = 10)");

        rest.resume(ConnectConstants.JDBC_SINK_DLQ_NAME);
        rest.waitForRunning(ConnectConstants.JDBC_SINK_DLQ_NAME, Duration.ofSeconds(60));
        waitFor("все 31 строка в таблице",
                () -> jdbcCount(ConnectConstants.SINK_TABLE) == SINK_ROWS + 1 + 10,
                Duration.ofSeconds(90));
        waitFor("lag=0 после resume",
                () -> lag(ConnectConstants.JDBC_SINK_DLQ_NAME, ConnectConstants.SINK_TOPIC) == 0,
                Duration.ofSeconds(30));
        System.out.println("    [7] resume: 10 записей доставлены (всего "
                + (SINK_ROWS + 1 + 10) + " строк), lag=0 — без потерь и дублей");
    }

    // ==================== [8] метрики, внутренние топики, финал ====================

    public void step08MetricsAndLag() {
        // Метрики worker'а: список не пуст; task-error-total >= 1 (poison была)
        List<JsonNode> allMetrics = rest.metrics(null);
        assertTrue(!allMetrics.isEmpty(), "GET /metrics вернул пустой список");
        JsonNode err = allMetrics.stream()
                .filter(m -> "task-error-total".equals(m.path("name").asText()))
                .findFirst().orElse(null);
        if (err != null) {
            assertTrue(err.path("value").asLong() >= 1,
                    "task-error-total должен быть >= 1 (poison была), а "
                            + err.path("value").asLong());
            System.out.println("    [8] task-error-total = " + err.path("value").asLong()
                    + " (poison-запись учтена в метриках)");
        } else {
            System.out.println("    [8] (мягко) метрика task-error-total не найдена в /metrics");
        }

        // Внутренние топики Connect: offsets и status реально используются
        waitFor("offsets закоммичены (тема " + ConnectConstants.OFFSETS_TOPIC + " не пуста)",
                () -> topicCount(ConnectConstants.OFFSETS_TOPIC) >= 1, Duration.ofSeconds(30));
        waitFor("status-тема не пуста",
                () -> topicCount(ConnectConstants.STATUS_TOPIC) >= 1, Duration.ofSeconds(30));
        System.out.println("    [8] " + ConnectConstants.OFFSETS_TOPIC + ": "
                + topicCount(ConnectConstants.OFFSETS_TOPIC) + " записей; "
                + ConnectConstants.STATUS_TOPIC + ": "
                + topicCount(ConnectConstants.STATUS_TOPIC) + " записей");

        long finalLag = lag(ConnectConstants.JDBC_SINK_DLQ_NAME, ConnectConstants.SINK_TOPIC);
        assertTrue(finalLag == 0, "финальный lag должен быть 0, а " + finalLag);
        System.out.println("    [8] финал: lag=0, строк в таблице "
                + jdbcCount(ConnectConstants.SINK_TABLE));

        // Убираем коннекторы (топики/таблицы — для инспекции руками)
        rest.deleteConnector(ConnectConstants.JDBC_SINK_DLQ_NAME);
        rest.deleteConnector(ConnectConstants.FILE_SOURCE_NAME);
        System.out.println("    [8] коннекторы удалены (топики/таблицы оставлены для инспекции)");
    }

    // ==================== помощники: Kafka ====================

    private void ensureTopic(String topic) throws Exception {
        try {
            admin.describeTopics(List.of(topic)).topicNameValues()
                    .get(topic).get(15, TimeUnit.SECONDS);
        } catch (Exception e) {
            admin.createTopics(List.of(new NewTopic(topic, PARTITIONS, (short) 1)))
                    .all().get(30, TimeUnit.SECONDS);
        }
    }

    private void send(ProducerRecord<String, String> record) throws Exception {
        producer.send(record).get(30, TimeUnit.SECONDS);
    }

    /** Все записи топика от earliest (уникальная группа — не мешаем sink-коннектору). */
    private List<ConsumerRecord<String, String>> consumeAll(String topic) {
        Properties cp = new Properties();
        cp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, ctx.clientBootstrap());
        cp.put(ConsumerConfig.GROUP_ID_CONFIG, "inspector-" + System.nanoTime());
        cp.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        cp.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        cp.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        cp.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        List<TopicPartition> partitions = topicPartitions(topic);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(cp)) {
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            List<ConsumerRecord<String, String>> out = new ArrayList<>();
            for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(2_000))) {
                out.add(r);
            }
            for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(1_000))) {
                out.add(r);
            }
            return out;
        }
    }

    private int topicCount(String topic) {
        return consumeAll(topic).size();
    }

    private List<TopicPartition> topicPartitions(String topic) {
        try {
            var desc = admin.describeTopics(List.of(topic)).topicNameValues()
                    .get(topic).get(15, TimeUnit.SECONDS);
            List<TopicPartition> out = new ArrayList<>();
            for (var p : desc.partitions()) {
                out.add(new TopicPartition(topic, p.partition()));
            }
            return out;
        } catch (Exception e) {
            throw new IllegalStateException("топик " + topic + " не описан: " + e.getMessage(), e);
        }
    }

    /** lag = Σ(endOffset - committedOffset) по партициям (нет коммита → 0). */
    private long lag(String groupId, String topic) {
        try (KafkaConsumer<String, String> consumer = newKafkaConsumer()) {
            Map<TopicPartition, Long> ends = consumer.endOffsets(topicPartitions(topic));
            Map<TopicPartition, OffsetAndMetadata> committed =
                    admin.listConsumerGroupOffsets(groupId)
                            .partitionsToOffsetAndMetadata().get(15, TimeUnit.SECONDS);
            long lag = 0;
            for (Map.Entry<TopicPartition, Long> e : ends.entrySet()) {
                OffsetAndMetadata c = committed.get(e.getKey());
                long committedOffset = c == null ? 0 : c.offset();
                lag += Math.max(0, e.getValue() - committedOffset);
            }
            return lag;
        } catch (Exception e) {
            throw new IllegalStateException("не удалось измерить lag " + groupId + ": "
                    + e.getMessage(), e);
        }
    }

    private KafkaConsumer<String, String> newKafkaConsumer() {
        Properties cp = new Properties();
        cp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, ctx.clientBootstrap());
        cp.put(ConsumerConfig.GROUP_ID_CONFIG, "lag-" + System.nanoTime());
        cp.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        cp.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        return new KafkaConsumer<>(cp);
    }

    /**
     * КIP-106: committed offsets группы → offset (для каждой партиции топика).
     * Та же механика, что и replay в analytics-service.
     */
    private void resetGroupOffsetsTo(String groupId, String topic, long offset) throws Exception {
        Map<TopicPartition, OffsetAndMetadata> newOffsets = new LinkedHashMap<>();
        for (TopicPartition tp : topicPartitions(topic)) {
            newOffsets.put(tp, new OffsetAndMetadata(offset));
        }
        admin.alterConsumerGroupOffsets(groupId, newOffsets).all().get(30, TimeUnit.SECONDS);
    }

    // ==================== помощники: Postgres ====================

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> jdbc(String sql) {
        try (Connection conn = DriverManager.getConnection(
                ctx.clientJdbcUrl(), ctx.jdbcUser(), ctx.jdbcPassword());
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            List<Map<String, Object>> out = new ArrayList<>();
            var md = rs.getMetaData();
            while (rs.next()) {
                Map<String, Object> row = new LinkedHashMap<>();
                for (int i = 1; i <= md.getColumnCount(); i++) {
                    row.put(md.getColumnLabel(i), rs.getObject(i));
                }
                out.add(row);
            }
            return out;
        } catch (Exception e) {
            throw new IllegalStateException("SQL " + sql + ": " + e.getMessage(), e);
        }
    }

    private void jdbcExecute(String sql) {
        try (Connection conn = DriverManager.getConnection(
                ctx.clientJdbcUrl(), ctx.jdbcUser(), ctx.jdbcPassword());
             Statement st = conn.createStatement()) {
            st.execute(sql);
        } catch (Exception e) {
            throw new IllegalStateException("SQL " + sql + ": " + e.getMessage(), e);
        }
    }

    /** Перезаписать файл N строками "line-1..line-N" (первая запись). */
    private void writeLines(java.nio.file.Path file, int n) throws java.io.IOException {
        StringBuilder sb = new StringBuilder();
        for (int i = 1; i <= n; i++) {
            sb.append("line-").append(i).append('\n');
        }
        java.nio.file.Files.writeString(file, sb.toString());
    }

    /** Дописать строки line-(n+1)..line-(n+m) к существующему файлу. */
    private void appendLines(java.nio.file.Path file, int m) throws java.io.IOException {
        long existing = java.nio.file.Files.readAllLines(file).size();
        StringBuilder sb = new StringBuilder();
        for (int i = 1; i <= m; i++) {
            sb.append("line-").append(existing + i).append('\n');
        }
        java.nio.file.Files.writeString(file, sb.toString(), java.nio.file.StandardOpenOption.APPEND);
    }

    private long jdbcCount(String table) {
        List<Map<String, Object>> rows =
                jdbc("SELECT COUNT(*) AS c FROM " + table);
        return rows.isEmpty() ? -1
                : ((Number) rows.get(0).get("c")).longValue();
    }

    // ==================== помощники: форматы и ожидание ====================

    /**
     * Запись в «диалекте» Connect: {"schema":{struct...},"data":{...}} —
     * то, что видит JDBC sink (value.converter.schemas.enable=true).
     */
    static String connectValue(int id, String name, double amount) {
        return "{\"schema\":{\"type\":\"struct\",\"name\":\"Order\",\"fields\":["
                + "{\"field\":\"id\",\"type\":\"int32\"},"
                + "{\"field\":\"name\",\"type\":\"string\"},"
                + "{\"field\":\"amount\",\"type\":\"float64\"}]},\"data\":{"
                + "\"id\":" + id + ",\"name\":\"" + name + "\",\"amount\":" + amount + "}}";
    }

    private static Map<String, String> cfg(String... kv) {
        Map<String, String> out = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            out.put(kv[i], kv[i + 1]);
        }
        return out;
    }

    private void waitFor(String what, java.util.function.BooleanSupplier condition, Duration timeout) {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(300);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted", e);
            }
        }
        throw new AssertionError("Не дождались: " + what + " (" + timeout + ")");
    }

    private static void assertTrue(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError(msg);
        }
    }

    @Override
    public void close() {
        producer.close();
        admin.close();
    }
}

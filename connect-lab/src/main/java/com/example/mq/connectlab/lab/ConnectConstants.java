package com.example.mq.connectlab.lab;

/**
 * Единственный источник правды для connect-lab (standalone + IT + compose):
 * имена образов, тем, таблиц, коннекторов, порты, пути.
 */
public final class ConnectConstants {

    private ConnectConstants() {
    }

    /**
     * Стандартный (vanilla) образ Apache Kafka. Дистрибутив содержит
     * коннекторы из коробки: connect/file (FileStreamSource) и connect/jdbc
     * (JdbcSink + postgres/mysql/h2 драйверы) — под plugin.path=/opt/kafka/connect.
     */
    public static final String KAFKA_IMAGE = "apache/kafka:3.7.0";

    public static final String POSTGRES_IMAGE = "postgres:16-alpine";

    /** Путь (в контейнере worker'а), где лежат файлы file-source коннектора. */
    public static final String CONNECT_DATA_DIR = "/opt/connect-data";
    public static final String SOURCE_FILE = "stream.txt";

    /** plugin.path стандартного дистрибутива (там connect/file, connect/jdbc). */
    public static final String PLUGIN_PATH = "/opt/kafka/connect";

    // --- коннекторы (имя коннектора = consumer group sink'а) ---
    public static final String FILE_SOURCE_NAME = "file-lines-source";
    public static final String JDBC_SINK_NAME = "orders-jdbc-sink";
    public static final String JDBC_SINK_DLQ_NAME = "orders-jdbc-sink-dlq";

    // --- темы ---
    /** file → topic (source). */
    public static final String SOURCE_TOPIC = "connect.source.lines";
    /** topic → Postgres (JDBC sink). */
    public static final String SINK_TOPIC = "connect.sink.orders";
    /** DLQ sink-коннектора (errors.deadletterqueue.topic.name). */
    public static final String DLQ_TOPIC = "connect.dlq";
    /** Внутренние топики Connect (offsets/configs/status). */
    public static final String OFFSETS_TOPIC = "connect-offsets";
    public static final String CONFIGS_TOPIC = "connect-configs";
    public static final String STATUS_TOPIC = "connect-status";

    // --- таблицы Postgres (sink) ---
    public static final String SINK_TABLE = "orders_sink";
    public static final String SINK_TABLE_DLQ = "orders_sink_dlq";

    // --- учётка Postgres (compose + IT: одно и то же) ---
    public static final String PG_USER = "connect";
    public static final String PG_PASSWORD = "connect";
    public static final String PG_DB = "connectdb";

    /**
     * Базовые properties worker'а (для compose и для IT — одинаковые;
     * bootstrap-адрес разный: в compose kafka:9092, в IT внутренний alias).
     * value.converter.schemas.enable=true — стандартный «диалект» Connect:
     * записи в темах выглядят как {"schema":{...},"data":{...}}.
     */
    public static final String KEY_CONVERTER = "org.apache.kafka.connect.storage.StringConverter";
    public static final String VALUE_CONVERTER = "org.apache.kafka.connect.json.JsonConverter";
}

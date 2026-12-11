package com.example.mq.securitylab.lab.kafka;

import com.example.mq.common.KafkaConstants;
import com.example.mq.securitylab.SecurityProperties;
import com.example.mq.securitylab.lab.SecurityConstants;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Сценарий {@code kafka-secure} (standalone против compose-профиля
 * {@code security}).
 *
 * <ol>
 *   <li>intruder <b>не может</b> публиковать в orders.events
 *       (TopicAuthorizationException — у него нет ACL);</li>
 *   <li>intruder <b>не может</b> читать orders.events (0 сообщений,
 *       describeTopics отклонён);</li>
 *   <li>orders-producer публикует 5 событий (acks=all) и <b>не может</b>
 *       писать в payments.events (у него нет ACL на этот топик);</li>
 *   <li>orders-consumer читает ровно свои 5 событий и <b>не видит</b>
 *       payments.events; коммит оффсетов проходит (ACL на группу).</li>
 * </ol>
 *
 * <p>Все подключения — SASL_SSL: TLS-шифрование + SASL/PLAIN-аутентификация
 * (каждый клиент — свой принципал) + авторизация по ACL на каждом запросе.
 */
@Component
public class KafkaSecurityDemo implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(KafkaSecurityDemo.class);
    private static final int MESSAGE_COUNT = 5;

    private final SecurityProperties props;

    public KafkaSecurityDemo(SecurityProperties props) {
        this.props = props;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (!"kafka-secure".equals(props.scenario())) {
            return;
        }
        try {
            run();
        } catch (Exception e) {
            log.error("kafka-secure: сценарий завершился ошибкой", e);
            System.exit(2);
        }
        System.exit(0);
    }

    private void run() throws Exception {
        log.info("=== Этап 15: Kafka — SASL/PLAIN + TLS + ACL (compose-профиль security) ===");
        Properties base = baseClientProps(props.kafka().bootstrap());

        log.info("[1] intruder пытается опубликовать в orders.events — должен получить TopicAuthorizationException");
        assertTrue(!canPublish(base, SecurityConstants.INTRUDER, SecurityConstants.INTRUDER_PASSWORD,
                        KafkaConstants.ORDERS_EVENTS_TOPIC),
                "intruder опубликовал сообщение — ACL не сработали!");

        log.info("[2] intruder пытается читать orders.events — 0 сообщений, describeTopics отклонён");
        assertTrue(cannotRead(base, SecurityConstants.INTRUDER, SecurityConstants.INTRUDER_PASSWORD,
                        KafkaConstants.ORDERS_EVENTS_TOPIC, 3000),
                "intruder прочитал сообщения — ACL не сработали!");
        try (Admin intruderAdmin = Admin.create(baseWith(base, SecurityConstants.INTRUDER, SecurityConstants.INTRUDER_PASSWORD))) {
            var futures = intruderAdmin.describeTopics(List.of(KafkaConstants.ORDERS_EVENTS_TOPIC))
                    .topicNameValues();
            boolean denied = false;
            try {
                futures.get(KafkaConstants.ORDERS_EVENTS_TOPIC).get(10, TimeUnit.SECONDS);
            } catch (ExecutionException ee) {
                for (Throwable t = ee.getCause(); t != null; t = t.getCause()) {
                    if (t instanceof TopicAuthorizationException) {
                        denied = true;
                        break;
                    }
                }
            }
            assertTrue(denied, "describeTopics от intruder не отклонён!");
        }
        log.info("    intruder: describeTopics -> TopicAuthorizationException");

        log.info("[3] orders-producer публикует {} событий в orders.events (acks=all)", MESSAGE_COUNT);
        Properties producerProps = producerProps(base,
                SecurityConstants.ORDERS_PRODUCER, SecurityConstants.ORDERS_PRODUCER_PASSWORD);
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {
            for (int i = 0; i < MESSAGE_COUNT; i++) {
                RecordMetadata md = producer.send(new ProducerRecord<>(
                        KafkaConstants.ORDERS_EVENTS_TOPIC, "order-" + i,
                        "{\"eventId\":\"evt-" + i + "\",\"eventType\":\"OrderCreated\"}"))
                        .get(30, TimeUnit.SECONDS);
                log.info("    событие evt-{} закоммичено: {} offset={} (подтверждено ISR)",
                        i, md.topic(), md.offset());
            }
            log.info("    orders-producer пытается писать в payments.events — отклонено:");
            assertTrue(!canPublish(base, SecurityConstants.ORDERS_PRODUCER,
                            SecurityConstants.ORDERS_PRODUCER_PASSWORD, KafkaConstants.PAYMENTS_EVENTS_TOPIC),
                    "producer записал в чужой топик — ACL не сработали!");
        }

        log.info("[4] orders-consumer читает orders.events и не видит payments.events");
        Properties consumerProps = consumerProps(base,
                SecurityConstants.ORDERS_CONSUMER, SecurityConstants.ORDERS_CONSUMER_PASSWORD,
                "orders-consumer-group");
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
            consumer.subscribe(List.of(KafkaConstants.ORDERS_EVENTS_TOPIC));
            Set<String> seen = new HashSet<>();
            long deadline = System.currentTimeMillis() + 30_000;
            while (seen.size() < MESSAGE_COUNT && System.currentTimeMillis() < deadline) {
                for (var rec : consumer.poll(Duration.ofSeconds(1))) {
                    seen.add(rec.value());
                }
            }
            assertTrue(seen.size() == MESSAGE_COUNT,
                    "consumer прочитал " + seen.size() + " из " + MESSAGE_COUNT);
            consumer.commitSync();
            log.info("    прочитано {} событий, оффсеты закоммичены", seen.size());
            consumer.subscribe(List.of(KafkaConstants.PAYMENTS_EVENTS_TOPIC));
            int forbidden = 0;
            deadline = System.currentTimeMillis() + 4000;
            while (System.currentTimeMillis() < deadline) {
                forbidden += consumer.poll(Duration.ofMillis(500)).count();
            }
            assertTrue(forbidden == 0, "consumer видит чужой топик: " + forbidden);
        }

        try (Admin admin = Admin.create(baseWith(base,
                SecurityConstants.ADMIN_USER, SecurityConstants.ADMIN_PASSWORD))) {
            var desc = admin.describeTopics(List.of(KafkaConstants.ORDERS_EVENTS_TOPIC))
                    .all().get(10, TimeUnit.SECONDS).get(KafkaConstants.ORDERS_EVENTS_TOPIC);
            int replicas = desc.partitions().get(0).replicas().size();
            int isr = desc.partitions().get(0).isr().size();
            log.info("    топик orders.events: replicas={} isr={} (RF=3, min.insync.replicas=2)", replicas, isr);
        }

        log.info("=== kafka-secure: все проверки пройдены ===");
    }

    // ============================ хелперы ============================

    private Properties baseClientProps(String bootstrap) throws Exception {
        Properties p = new Properties();
        p.put("bootstrap.servers", bootstrap);
        p.put("security.protocol", "SASL_SSL");
        p.put("sasl.mechanism", "PLAIN");
        p.put("ssl.truststore.location", props.certs().truststorePath());
        p.put("ssl.truststore.password", props.certs().storePassword());
        p.put("ssl.truststore.type", "PKCS12");
        p.put("ssl.endpoint.identification.algorithm", "https");
        log.info("truststore: {} (CA: {})", props.certs().truststorePath(),
                truststoreSubject(props.certs().truststorePath(), props.certs().storePassword()));
        return p;
    }

    private static String truststoreSubject(String path, String password) {
        try {
            KeyStore ks = KeyStore.getInstance("PKCS12");
            try (InputStream in = Files.newInputStream(Path.of(path))) {
                ks.load(in, password.toCharArray());
            }
            Certificate c = ks.getCertificate(ks.aliases().nextElement());
            return ((X509Certificate) c).getSubjectX500Principal().getName();
        } catch (Exception e) {
            return "<не прочитан: " + e.getMessage() + ">";
        }
    }

    private Properties baseWith(Properties base, String user, String password) {
        Properties p = new Properties();
        p.putAll(base);
        p.put("sasl.jaas.config",
                "org.apache.kafka.common.security.plain.PlainLoginModule required "
                        + "username=\"" + user + "\" password=\"" + password + "\";");
        return p;
    }

    private Properties producerProps(Properties base, String user, String password) {
        Properties p = baseWith(base, user, password);
        p.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        p.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        p.put("acks", "all");
        return p;
    }

    private Properties consumerProps(Properties base, String user, String password, String group) {
        Properties p = baseWith(base, user, password);
        p.put("group.id", group);
        p.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        p.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        p.put("enable.auto.commit", "false");
        p.put("auto.offset.reset", "earliest");
        return p;
    }

    /** true, если publish отклонён авторизацией. */
    private boolean canPublish(Properties base, String user, String password, String topic) {
        Properties p = producerProps(base, user, password);
        p.put("delivery.timeout.ms", "15000");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            producer.send(new ProducerRecord<>(topic, "intruder-key", "intruder-payload"))
                    .get(30, TimeUnit.SECONDS);
            return false;
        } catch (Exception e) {
            Throwable cause = e;
            boolean auth = false;
            while (cause != null) {
                if (cause instanceof TopicAuthorizationException) {
                    auth = true;
                }
                cause = cause.getCause();
            }
            if (!auth) {
                log.warn("    publish отклонён не авторизацией: {}", e.getMessage());
            }
            return auth;
        }
    }

    /** true, если consumer не получил ни одного сообщения за timeout. */
    private boolean cannotRead(Properties base, String user, String password, String topic, long timeoutMs) {
        Properties p = consumerProps(base, user, password, "intruder-group-" + System.nanoTime());
        p.put("max.poll.interval.ms", "10000");
        int received = 0;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + timeoutMs;
            while (System.currentTimeMillis() < deadline) {
                received += consumer.poll(Duration.ofSeconds(1)).count();
            }
        }
        return received == 0;
    }

    private static void assertTrue(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException("PРОВЕРКА ПРОВАЛЕНА: " + message);
        }
        log.info("    OK");
    }
}

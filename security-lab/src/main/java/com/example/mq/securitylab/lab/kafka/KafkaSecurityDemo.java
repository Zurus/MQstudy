package com.example.mq.securitylab.lab.kafka;

import com.example.mq.securitylab.SecurityProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

/**
 * ЗАГЛУШКА (ветка learn, P5c): демо Kafka Security вырезано —
 * вернётся в задаче 34 (SASL/PLAIN + TLS + per-service ACL).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:security-lab/src/main/java/com/example/mq/securitylab/lab/kafka/KafkaSecurityDemo.java</pre>
 *
 * <p>Было в эталоне (compose-профиль security: 3-нодовый KRaft +
 * JAAS PLAIN, сертификаты infra/security/certs):
 * <ol>
 *   <li>интрузер publish в orders.events → TopicAuthorizationException;</li>
 *   <li>интрузер read + describeTopics → отклонены, 0 сообщений;</li>
 *   <li>producer сервиса (order-producer) → СВОЯ тема OK (5 записей),
 *       чужая → refused;</li>
 *   <li>consumer: своя тема + commitSync OK, чужая группа → ничего
 *       не читает.</li>
 * </ol>
 *
 * <p>Заглушка сохраняет каркас (ApplicationRunner, guard по
 * {@code app.scenario=kafka-secure}); при запуске сценария —
 * UnsupportedOperationException («задача 34»).
 */
@Component
public class KafkaSecurityDemo implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(KafkaSecurityDemo.class);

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
        // заглушка: задача 34 — SASL/PLAIN + TLS + per-service ACL
        // (интрузер -> refused, сервис -> только своя тема, consumer ->
        //  только своя группа) против compose-профиля security
        throw new UnsupportedOperationException(
                "задача 34: Kafka Security (SASL/PLAIN + TLS + per-service ACL: "
                        + "интрузер, producer, consumer)");
    }
}

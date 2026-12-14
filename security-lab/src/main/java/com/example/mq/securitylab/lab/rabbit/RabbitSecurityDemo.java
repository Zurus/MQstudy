package com.example.mq.securitylab.lab.rabbit;

import com.example.mq.securitylab.SecurityProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

/**
 * ЗАГЛУШКА (ветка learn, P5c): демо RabbitMQ Security вырезано —
 * вернётся в задаче 34 (AMQPS + per-service users + vhost + мин. права).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:security-lab/src/main/java/com/example/mq/securitylab/lab/rabbit/RabbitSecurityDemo.java</pre>
 *
 * <p>Было в эталоне (compose-профиль security: 3× rabbitmq-secure,
 * AMQPS, vhost'ы, минимум прав):
 * <ol>
 *   <li>TLS: подключение order-producer по AMQPS — должно пройти;</li>
 *   <li>анонимный доступ: guest/guest (vhost orders и vhost /) —
 *       ACCESS_REFUSED (гость удалён);</li>
 *   <li>перекрёстный vhost: order-producer в vhost payments — refused;</li>
 *   <li>права: producer без read permission — publish OK / basicGet
 *       refused; consumer без write — read OK / publish refused.</li>
 * </ol>
 *
 * <p>Заглушка сохраняет каркас (ApplicationRunner, guard по
 * {@code app.scenario=rabbit-secure}); при запуске сценария —
 * UnsupportedOperationException («задача 34»).
 */
@Component
public class RabbitSecurityDemo implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(RabbitSecurityDemo.class);

    private final SecurityProperties props;

    public RabbitSecurityDemo(SecurityProperties props) {
        this.props = props;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (!"rabbit-secure".equals(props.scenario())) {
            return;
        }
        try {
            run();
        } catch (Exception e) {
            log.error("rabbit-secure: сценарий завершился ошибкой", e);
            System.exit(2);
        }
        System.exit(0);
    }

    private void run() throws Exception {
        // заглушка: задача 34 — AMQPS (TLS) + per-service users + vhost
        // + минимальные права (guest refused, cross-vhost refused,
        // producer без read / consumer без write)
        throw new UnsupportedOperationException(
                "задача 34: RabbitMQ Security (AMQPS, per-service users, "
                        + "vhost'ы, минимальные права)");
    }
}

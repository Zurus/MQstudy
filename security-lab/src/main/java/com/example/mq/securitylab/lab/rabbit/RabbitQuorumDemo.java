package com.example.mq.securitylab.lab.rabbit;

import com.example.mq.securitylab.SecurityProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

/**
 * ЗАГЛУШКА (ветка learn, P5c): демо quorum queues вырезано —
 * вернётся в задаче 35 (quorum queue + publisher confirms + падение узла).
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:security-lab/src/main/java/com/example/mq/securitylab/lab/rabbit/RabbitQuorumDemo.java</pre>
 *
 * <p>Было в эталоне (3-нодовой кластер, quorum queue orders.events.q
 * с 3 репликами, management API):
 * <ol>
 *   <li>реплики quorum queue: ожидаем 3 узла;</li>
 *   <li>publisher confirms: N publish'ей — все подтверждены
 *       (confirmSelect + waitForConfirms) = majority commit;</li>
 *   <li>остановка узла (docker compose stop): подтверждённые
 *       сообщения ПЕРЕЖИВАЮТ (majority жива);</li>
 *   <li>возврат узла: нода ДОГОНЯЕТ из журнала (journal replay),
 *       replicas снова 3.</li>
 * </ol>
 *
 * <p>Заглушка сохраняет каркас (ApplicationRunner, guard по
 * {@code app.scenario=rabbit-quorum}); при запуске сценария —
 * UnsupportedOperationException («задача 35»).
 */
@Component
public class RabbitQuorumDemo implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(RabbitQuorumDemo.class);

    private final SecurityProperties props;

    public RabbitQuorumDemo(SecurityProperties props) {
        this.props = props;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (!"rabbit-quorum".equals(props.scenario())) {
            return;
        }
        try {
            run();
        } catch (Exception e) {
            log.error("rabbit-quorum: сценарий завершился ошибкой", e);
            System.exit(2);
        }
        System.exit(0);
    }

    private void run() throws Exception {
        // заглушка: задача 35 — quorum queue (replicas=3) + publisher
        // confirms + остановка узла (подтверждённые переживают) +
        // догон узла из журнала
        throw new UnsupportedOperationException(
                "задача 35: RabbitMQ quorum queues (publisher confirms, "
                        + "выживание при падении узла, догон из журнала)");
    }
}

package com.example.mq.connectlab.lab;

import com.example.mq.connectlab.ConnectProperties;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

/**
 * ЗАГЛУШКА (ветка learn, P5c): standalone-запуск сценариев Kafka Connect
 * вырезан — вернётся в задаче 38.
 *
 * <p>Эталон (тег reference/v1.0):
 * <pre>git show reference/v1.0:connect-lab/src/main/java/com/example/mq/connectlab/lab/ConnectLab.java</pre>
 *
 * <p>Стandalone-запуск сценариев против compose-профиля {@code connect}:
 *
 * <pre>
 *   docker compose --profile connect up -d        # kafka + connect worker + postgres
 *   mvn -pl connect-lab spring-boot:run           # все шаги [0]..[8]
 *   mvn -pl connect-lab spring-boot:run -Dspring-boot.run.arguments=\
 *       "--app.connect.steps=1,2,3"               # только часть шагов
 *   docker compose --profile connect down -v      # убрать
 * </pre>
 *
 * <p>Тот же набор сценариев в автоматическом режиме (Testcontainers) —
 * вернётся с задачей 38 (см. эталон).
 *
 * <p>Заглушка сохраняет каркас (ApplicationRunner, guard по
 * {@code app.scenario=connect}); при запуске сценария —
 * UnsupportedOperationException («задача 38»).
 */
@Component
public class ConnectLab implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(ConnectLab.class);

    private final ConnectProperties props;
    private final ObjectMapper json;

    public ConnectLab(ConnectProperties props, ObjectMapper json) {
        this.props = props;
        this.json = json;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (!"connect".equals(props.scenario())) {
            return;
        }
        try {
            run();
        } catch (Exception e) {
            log.error("connect: сценарий завершился ошибкой", e);
            System.exit(2);
        }
        System.exit(0);
    }

    private void run() throws Exception {
        // заглушка: задача 38 — шаги [0]..[8] через ConnectScenarios
        // (ConnectRestClient остаётся — клиент REST API Connect worker'а)
        throw new UnsupportedOperationException(
                "задача 38: сценарии Kafka Connect (file source, JDBC sink, "
                        + "poison/DLQ, pause/resume, metrics)");
    }
}

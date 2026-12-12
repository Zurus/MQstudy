package com.example.mq.connectlab.lab;

import com.example.mq.connectlab.ConnectProperties;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.nio.file.Files;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Standalone-запуск сценариев против compose-профиля {@code connect}:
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
 * {@code ConnectLabIntegrationTest} в src/test.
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
        log.info("=== Этап 17: Kafka Connect (compose-профиль connect) ===");
        log.info("    kafka={} connect={} pg={}",
                props.kafka().bootstrap(), props.connect().url(), props.postgres().jdbcUrl());

        var fileDir = java.nio.file.Path.of(props.file().dir());
        Files.createDirectories(fileDir);

        ConnectContext ctx = new ConnectContext(
                props.kafka().bootstrap(),
                props.connect().url(),
                props.postgres().jdbcUrl(),
                props.postgres().connectorJdbcUrl(),
                props.postgres().user(),
                props.postgres().password(),
                fileDir,
                json);

        try (ConnectRestClient rest = new ConnectRestClient(ctx.connectBaseUrl(), json)) {
            log.info("    ждём, пока Connect worker поднимет REST API ...");
            rest.waitForWorkerUp(java.time.Duration.ofSeconds(120));

            try (ConnectScenarios s = new ConnectScenarios(ctx, rest)) {
                for (int step : steps()) {
                    switch (step) {
                        case 0 -> s.step00CleanSlate();
                        case 1 -> s.step01WorkerAndPlugins();
                        case 2 -> s.step02FileSourceToTopic();
                        case 3 -> s.step03JdbcSinkToPostgres();
                        case 4 -> s.step04ResetOffsetsUpsert();
                        case 5 -> s.step05PoisonFreezesTask();
                        case 6 -> s.step06DlqRescuesStream();
                        case 7 -> s.step07PauseResumeNoLoss();
                        case 8 -> s.step08MetricsAndLag();
                        default -> throw new IllegalArgumentException("неизвестный шаг: " + step);
                    }
                }
            }
        }
        log.info("=== connect: все шаги пройдены ===");
    }

    private List<Integer> steps() {
        if (props.steps() == null || props.steps().isBlank()) {
            return List.of(0, 1, 2, 3, 4, 5, 6, 7, 8);
        }
        return java.util.Arrays.stream(props.steps().split(","))
                .map(String::trim)
                .filter(x -> !x.isEmpty())
                .map(Integer::parseInt)
                .sorted()
                .collect(Collectors.toList());
    }
}

package com.example.mq.loadlab;

import com.example.mq.loadlab.lab.LoadRunner;
import com.example.mq.loadlab.lab.LoadScenarioConfig;
import com.example.mq.loadlab.lab.LoadScenarioOutcome;
import com.example.mq.loadlab.lab.LoadScenarios;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Bean;

/**
 * Этап 14: standalone-запуск нагрузочной лаборатории против ЛЮБОЙ
 * живой Kafka (локальный broker из docker-compose, тестовый и т.д.):
 *
 * <pre>
 *   # базовые 1 000 заказов
 *   mvn -pl load-lab spring-boot:run -Dspring-boot.run.args="--app.load.scenario=baseline1000"
 *
 *   # 10 000 заказов, медленный consumer (backlog -> drain)
 *   mvn -pl load-lab spring-boot:run -Dspring-boot.run.args="--app.load.scenario=load10000"
 *
 *   # баланс consumer group / redelivery / rate limit / circuit breaker
 *   --app.load.scenario=share | redelivery | rate-limit | breaker
 *
 *   # свой broker
 *   --app.kafka.bootstrap-servers=localhost:9092
 * </pre>
 *
 * <p>По завершении сценария в консоль печатается отчёт
 * (throughput, e2e latency p50/p95/p99, peak/end lag, per-member,
 * gateway-статистика) — те же данные, что и в
 * {@code LoadLabIntegrationTest} (Testcontainers).
 */
@SpringBootApplication
public class LoadLabApplication {

    public static void main(String[] args) {
        SpringApplication app = new SpringApplication(LoadLabApplication.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        app.run(args);
    }

    @Bean
    CommandLineRunner runLoadLab(String[] args, org.springframework.core.env.Environment env) {
        return a -> {
            String scenario = env.getProperty("app.load.scenario", "baseline1000");
            String bootstrap = env.getProperty("app.kafka.bootstrap-servers", "localhost:9092");
            LoadScenarioConfig cfg = switch (scenario) {
                case "baseline1000" -> LoadScenarios.baseline1000(bootstrap);
                case "load10000" -> LoadScenarios.load10000SlowConsumer(bootstrap);
                case "share" -> LoadScenarios.multipleConsumersShareLoad(bootstrap);
                case "redelivery" -> LoadScenarios.redeliveryNoDuplicates(bootstrap);
                case "rate-limit" -> LoadScenarios.rateLimitedGateway(bootstrap);
                case "breaker" -> LoadScenarios.circuitBreakerProtectsGateway(bootstrap);
                default -> throw new IllegalArgumentException(
                        "unknown scenario: " + scenario + " (baseline1000|load10000|share|"
                                + "redelivery|rate-limit|breaker)");
            };
            LoadRunner runner = new LoadRunner();
            LoadScenarioOutcome outcome = runner.run(cfg);
            System.out.println(outcome.summary());
        };
    }
}

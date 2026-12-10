package com.example.mq.exactlyoncelab;

import com.example.mq.exactlyoncelab.lab.LabRunner;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

/**
 * Этап 13: лаборатория delivery semantics.
 *
 * <p>Запуск против живого Kafka (Testcontainers-стенд, docker-compose из
 * корня репо или локальный брокер):
 * <pre>
 *   mvn -pl exactly-once-lab spring-boot:run \
 *       -Dspring-boot.run.arguments=--kafka.bootstrap-servers=localhost:9092
 * </pre>
 * Консольный вывод: 4 сценария (at-most-once / at-least-once /
 * effectively-once / EOS Kafka Streams) с крашем посреди обработки и
 * итоговой таблицей «потери/дубли/эффекты».
 */
@SpringBootApplication
public class ExactlyOnceLabApplication {

    public static void main(String[] args) {
        SpringApplication.run(ExactlyOnceLabApplication.class, args);
    }

    @Bean
    CommandLineRunner lab(@Value("${kafka.bootstrap-servers}") String bootstrap,
                          @Value("${lab.records}") int records,
                          @Value("${lab.crash-at}") int crashAt) {
        return args -> new LabRunner().run(bootstrap, records, crashAt);
    }
}

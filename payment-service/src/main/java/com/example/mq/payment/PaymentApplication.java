package com.example.mq.payment;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Платёжный сервис.
 *
 * <p>{@code KafkaAdminAutoConfiguration} (если присутствует в версии Boot)
 * отключена строкой: Spring Kafka сама не создаёт топики — топики
 * declares'ивает KafkaAdmin order-service (single source of truth, как
 * RabbitTopology в common).
 */
@SpringBootApplication(excludeName = "org.springframework.boot.autoconfigure.kafka.KafkaAdminAutoConfiguration")
public class PaymentApplication {

    public static void main(String[] args) {
        SpringApplication.run(PaymentApplication.class, args);
    }
}

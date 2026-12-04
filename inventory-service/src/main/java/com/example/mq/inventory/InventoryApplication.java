package com.example.mq.inventory;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * inventory-service (этап 4 — маршрутизация RabbitMQ): резервирует «товар»
 * по событию OrderCreated.
 *
 * <ul>
 *   <li>consumer: очередь {@code inventory.order-created} (TOPIC exchange,
 *       binding key {@code order.created});</li>
 *   <li>producer: {@code InventoryReserved} / {@code InventoryFailed}
 *       (TOPIC + копия в FANOUT для audit);</li>
 *   <li>БД: PostgreSQL inventorydb (таблица reservations).</li>
 * </ul>
 */
@SpringBootApplication(excludeName = "org.springframework.boot.autoconfigure.kafka.KafkaAdminAutoConfiguration")
public class InventoryApplication {

    public static void main(String[] args) {
        SpringApplication.run(InventoryApplication.class, args);
    }
}

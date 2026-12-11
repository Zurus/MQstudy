package com.example.mq.securitylab;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Параметры security-лаборатории (standalone-режим против compose-профиля
 * {@code security}).
 *
 * <pre>
 * app.security.scenario=kafka-secure     # kafka-secure | rabbit-secure | rabbit-quorum
 * app.security.kafka.bootstrap=localhost:19091,localhost:19092,localhost:19093
 * app.security.rabbit.host=localhost
 * app.security.rabbit.amqps-port=15671
 * </pre>
 */
@ConfigurationProperties(prefix = "app.security")
public record SecurityProperties(
        String scenario,
        Kafka kafka,
        Rabbit rabbit,
        Certs certs) {

    public record Kafka(String bootstrap) {
    }

    public record Rabbit(String host, Integer amqpsPort, Integer mgmtPort) {
    }

    /** PKCS12 truststore (CA) для standalone-сценариев: infra/security/certs. */
    public record Certs(String truststorePath, String storePassword) {
    }
}

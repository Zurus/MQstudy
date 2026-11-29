package com.example.mq.order.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Настройки подключения к payment-service. */
@ConfigurationProperties(prefix = "app.payment-service")
public record PaymentServiceProperties(
        String baseUrl,
        int connectTimeoutMs,
        int readTimeoutMs) {

    public PaymentServiceProperties {
        if (connectTimeoutMs <= 0) connectTimeoutMs = 2000;
        if (readTimeoutMs <= 0) readTimeoutMs = 5000;
    }
}

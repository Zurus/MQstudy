package com.example.mq.securitylab.test;

import org.testcontainers.DockerClientFactory;

/**
 * Проверка доступности Docker (Testcontainers) с понятным сообщением.
 * Без Docker интеграционные тесты безопасности пропускаются, а не падают:
 * unit-тесты и остальные IT модулей при этом работают.
 */
public final class DockerCondition {

    private DockerCondition() {
    }

    public static boolean isDockerAvailable() {
        try {
            return DockerClientFactory.instance().isDockerAvailable();
        } catch (Throwable t) {
            System.out.println("Docker недоступен для security-lab IT: " + t.getMessage());
            return false;
        }
    }
}

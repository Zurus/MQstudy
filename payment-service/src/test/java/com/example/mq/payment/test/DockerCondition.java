package com.example.mq.payment.test;

import org.testcontainers.DockerClientFactory;

/**
 * Класс-тесты с Testcontainers исполняются только при наличии Docker-демона.
 * Без Docker они помечаются как disabled (skipped), а не как failure.
 */
public final class DockerCondition {

    private DockerCondition() {
    }

    public static boolean isDockerAvailable() {
        return DockerClientFactory.instance().isDockerAvailable();
    }
}

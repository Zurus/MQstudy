package com.example.mq.exactlyoncelab.test;

import org.testcontainers.DockerClientFactory;

/**
 * Тесты с Testcontainers исполняются только при наличии Docker-демона.
 * Без Docker они помечаются как disabled (skipped), а не как failure.
 */
public final class DockerCondition {

    private DockerCondition() {
    }

    public static boolean isDockerAvailable() {
        return DockerClientFactory.instance().isDockerAvailable();
    }
}

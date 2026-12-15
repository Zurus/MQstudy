package com.example.mq.tasks.test;

import org.testcontainers.DockerClientFactory;

/**
 * Тесты с Testcontainers исполняются только при наличии Docker-демона.
 * Без Docker они помечаются как disabled (skipped), а не как failure.
 *
 * <p>Паттерн: {@code @EnabledIf("com.example.mq.tasks.test.DockerCondition#isDockerAvailable")}
 *
 * <p>Скопирован из ветки learn (лабораторные модули); общий экземпляр
 * для тестового модуля tasks.
 */
public final class DockerCondition {

    private DockerCondition() {
    }

    public static boolean isDockerAvailable() {
        return DockerClientFactory.instance().isDockerAvailable();
    }
}

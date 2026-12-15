package com.example.mq.tasks.test;

import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Живые Spring-контексты сервисов в тестовой JVM (общий паттерн тестов
 * заданий; извлечён из FinalIncidentIntegrationTest в main, тег
 * reference/v1.0).
 *
 * <p>Каждый {@link #start} поднимает НОВЫЙ контекст сервиса на СЛУЧАЙНОМ
 * порту ({@code server.port=0}) — можно запустить несколько сервисов
 * ИЛИ НЕСКОЛЬКО ЭКЗЕМПЛЯРОВ ОДНОГО СЕРВИСА (масштабирование репликами
 * в одной consumer group, как в production — финальный инцидент):
 *
 * <pre>
 * try (var apps = new ServiceApps()) {
 *     var order = apps.start(OrderApplication.class,
 *             "--app.rabbitmq.enabled=true",
 *             "--spring.rabbitmq.host=" + rabbit.host(),
 *             "--spring.rabbitmq.port=" + rabbit.amqpPort());
 *     var payA = apps.start(PaymentApplication.class, ...);
 *     var payB = apps.start(PaymentApplication.class, ...);  // второй экземпляр
 *     var restTemplate = new TestRestTemplate();
 *     var resp = restTemplate.postForObject(ServiceApps.baseUrl(order), "/api/orders", ...);
 * }
 * </pre>
 *
 * <p>Перекрывающие свойства передаются аргументами
 * ({@code --spring.datasource.url=...}) — они имеют приоритет над
 * application.yml сервиса.
 *
 * <p>{@link #close} (try-with-resources) закрывает все контексты
 * в обратном порядке.
 */
public final class ServiceApps implements AutoCloseable {

    private final List<ConfigurableApplicationContext> contexts = new ArrayList<>();

    /**
     * Поднять сервис (новый Spring-контекст, случайный порт).
     *
     * @param application класс приложения сервиса
     *                    (OrderApplication/PaymentApplication/...);
     * @param extraProperties свойства-переопределения
     *                        ({@code "--spring.datasource.url=..."}) —
     *                        приоритет над application.yml.
     */
    public ConfigurableApplicationContext start(Class<?> application,
                                                String... extraProperties) {
        String[] args = new String[1 + extraProperties.length];
        args[0] = "--server.port=0";
        System.arraycopy(extraProperties, 0, args, 1, extraProperties.length);
        ConfigurableApplicationContext ctx =
                new SpringApplicationBuilder(application)
                        .web(WebApplicationType.SERVLET)
                        .run(args);
        contexts.add(ctx);
        return ctx;
    }

    /** Поднятые контексты (неизменяемая копия). */
    public List<ConfigurableApplicationContext> contexts() {
        return Collections.unmodifiableList(new ArrayList<>(contexts));
    }

    /**
     * Базовый URL поднятого экземпляра (из {@code local.server.port}) —
     * для TestRestTemplate.
     */
    public static String baseUrl(ConfigurableApplicationContext ctx) {
        return "http://localhost:"
                + ctx.getEnvironment().getProperty("local.server.port", Integer.class);
    }

    /** Закрыть все контексты (обратный порядок). */
    @Override
    public void close() {
        for (int i = contexts.size() - 1; i >= 0; i--) {
            try {
                contexts.get(i).close();
            } catch (Exception ignore) {
                // контекст мог быть уже закрыт/сломан предыдущим шагом теста
            }
        }
        contexts.clear();
    }
}

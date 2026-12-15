package com.example.mq.tasks.test;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.GetResponse;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import java.time.Duration;
import java.util.Map;

/**
 * «Голый» AMQP-клиент для тестов заданий: прямое чтение/публикация
 * сообщений (не через сервисы и не через REST) — глубина очереди,
 * {@code basicGet}, raw-публикация JSON, остановка/запуск брокера.
 */
public final class Amqp {

    private Amqp() {
    }

    /** Connection factory к тестовому брокеру (свой, без кэша между тестами). */
    public static ConnectionFactory factory(TestRabbitBroker broker) {
        CachingConnectionFactory cf = new CachingConnectionFactory();
        cf.setUri(broker.amqpUrl());
        cf.setConnectionTimeout(5000);
        return cf;
    }

    /** {@link RabbitTemplate} к тестовому брокеру (для прямых AMQP-проверок). */
    public static RabbitTemplate template(TestRabbitBroker broker) {
        return new RabbitTemplate(factory(broker));
    }

    /** Глубина очереди (ready), -1 если очереди нет. */
    public static int depth(RabbitTemplate rabbit, String queue) {
        try {
            AMQP.Queue.DeclareOk ok =
                    rabbit.execute(ch -> ch.queueDeclarePassive(queue));
            return ok == null ? -1 : ok.getMessageCount();
        } catch (Exception e) {
            return -1; // очереди нет (NOT_FOUND)
        }
    }

    /** Взять сообщение из очереди с auto-ack (basicGet), null если пусто. */
    public static GetResponse receive(RabbitTemplate rabbit, String queue) {
        return rabbit.execute(ch -> ch.basicGet(queue, true));
    }

    /**
     * Прямая публикация raw-JSON (без MessageConverter сервиса):
     *
     * @param exchange   exchange; {@code ""} — прямая доставка в очередь;
     * @param headers    заголовки (например, {@code __TypeId__}); может быть null;
     * @param persistent persistent-флаг сообщения.
     */
    public static void publishJson(RabbitTemplate rabbit, String exchange, String routingKey,
                                   byte[] body, Map<String, Object> headers, boolean persistent) {
        rabbit.execute(ch -> {
            AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                    .contentType("application/json")
                    .deliveryMode(persistent ? 2 : 1)
                    .headers(headers)
                    .build();
            ch.basicPublish(exchange, routingKey, props, body);
            return null;
        });
    }

    /**
     * Остановить брокер ВНУТРИ работающего контейнера
     * ({@code rabbitmqctl stop_app}): контейнер и mapped-порты сохраняются,
     * AMQP-подключения ложатся. (Альтернатива container.stop() с новым портом.)
     */
    public static void stopBroker(TestRabbitBroker broker) {
        exec(broker, "rabbitmqctl", "stop_app");
        awaitUp(broker, Duration.ofSeconds(30), false);
    }

    /** Запустить брокер обратно ({@code rabbitmqctl start_app}). */
    public static void startBroker(TestRabbitBroker broker) {
        exec(broker, "rabbitmqctl", "start_app");
        awaitUp(broker, Duration.ofSeconds(30), true);
    }

    private static void exec(TestRabbitBroker broker, String... command) {
        try {
            var result = broker.container().execInContainer(command);
            if (result.getExitCode() != 0) {
                throw new IllegalStateException(
                        "rabbitmqctl " + String.join(" ", command)
                                + ": exit=" + result.getExitCode() + ", stderr=" + result.getStderr());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (Exception e) {
            throw new IllegalStateException("rabbitmqctl " + String.join(" ", command), e);
        }
    }

    private static void awaitUp(TestRabbitBroker broker, Duration timeout, boolean wantUp) {
        com.rabbitmq.client.ConnectionFactory cf =
                new com.rabbitmq.client.ConnectionFactory();
        cf.setHost(broker.host());
        cf.setPort(broker.amqpPort());
        cf.setUsername(broker.username());
        cf.setPassword(broker.password());
        cf.setConnectionTimeout(2000);

        long deadline = System.nanoTime() + timeout.toNanos();
        boolean up = false;
        while (System.nanoTime() < deadline) {
            try (var connection = cf.newConnection("task-test-probe")) {
                up = true;
            } catch (Exception e) {
                up = false;
            }
            if (up == wantUp) {
                return;
            }
            sleep(500);
        }
        throw new IllegalStateException("RabbitMQ "
                + (wantUp ? "не поднялся" : "не лёг") + " за " + timeout
                + " (host=" + broker.host() + ":" + broker.amqpPort() + ")");
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}

package com.example.mq.analytics;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/**
 * Этап 16: analytics-service — stateful-обработка событий Kafka Streams.
 *
 * <p>Топология читает {@code orders.events} и {@code payments.events}
 * (конверт {@link com.example.mq.common.EventEnvelope}) и считает статистику
 * на state store:
 *
 * <ul>
 *   <li>заказов на товар (OrderCreated), суммарная оплаченная сумма (PaymentCompleted);</li>
 *   <li>количество заказов по статусам (CREATED/PAID/CANCELLED/CONFIRMED/FAILED);</li>
 *   <li>оконные агрегаты (количество заказов на товар за окно времени).</li>
 * </ul>
 *
 * <p>Особенности, которые здесь намеренно показаны:
 *
 * <ul>
 *   <li><b>state store (RocksDB) + changelog topic</b> — состояние переживает
 *       рестарт: при старте задача восстанавливает store из changelog;</li>
 *   <li><b>late events</b> — событие, пришедшее «из прошлого» (event time ниже
 *       watermark больше чем на grace), не попадает в агрегаты, а уходит в
 *       late-топик (аналог DLT для опоздавших событий);</li>
 *   <li><b>replay</b> — повторная обработка с самого начала (offsets ->
 *       earliest + очистка stateDir) НЕ «смазывает» статистику, потому что
 *       агрегаты (count/sum) строимы заново с нуля;</li>
 *   <li><b>exactly-once</b> (processing.guarantee=exactly_once_v2) — дубли
 *       доставки не дают двойного учёта;</li>
 *   <li><b>метрики</b> — input/output rate, размер state store, e2e-latency,
 *       commit interval (см. README «Этап 16»).</li>
 * </ul>
 */
@SpringBootApplication
@EnableConfigurationProperties(AnalyticsProperties.class)
public class AnalyticsServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(AnalyticsServiceApplication.class, args);
    }
}

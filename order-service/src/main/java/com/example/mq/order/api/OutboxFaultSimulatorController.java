package com.example.mq.order.api;

import com.example.mq.order.outbox.OutboxRelay;
import com.example.mq.order.simulator.OutboxFaultSimulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.util.Locale;

/**
 * Этап 7 (transactional outbox): учебные хуки вокруг outbox/relay
 * (интеграционные тесты, ручное демо; см. README «Этап 7»).
 *
 * <ul>
 *   <li>{@code POST /internal/outbox/fault/after-order-save} — сбой в
 *       бизнес-транзакции между сохранением заказа и записью outbox
 *       (one-shot): откат, заказ и событие не появляются;</li>
 *   <li>{@code POST /internal/outbox/fault/after-publish} — сбой в relay
 *       между публикацией и пометкой PROCESSED (one-shot): репликация
 *       события в топик, дубль гасит идемпотентность consumer'а;</li>
 *   <li>этап 13: {@code POST /internal/outbox/fault/mid-transaction} — сбой
 *       ВНУТРИ Kafka-транзакции (transactional outbox, группа из 2+ записей
 *       одного агрегата): транзакция abort'ится — НИ ОДНА запись группы не
 *       видна read_committed consumer'ам, relay повторяет всю группу;</li>
 *   <li>{@code POST/DELETE /internal/outbox/relay/pause} — «крах relay
 *       после commit»: события копятся в outbox, после resume
 *       публикуются (без потерь);</li>
 *   <li>{@code DELETE ...fault/{point}} — снять сбой.</li>
 * </ul>
 *
 * <p>Только Kafka-режим: outbox/relay существуют только при
 * {@code app.kafka.enabled=true} (в Rabbit-режиме бёна OutboxRelay нет —
 * контроллер без условия ронял бы контекст).
 */
@RestController
@RequestMapping("/internal/outbox")
@ConditionalOnProperty(prefix = "app.kafka", name = "enabled", havingValue = "true")
public class OutboxFaultSimulatorController {

    private static final Logger log = LoggerFactory.getLogger(OutboxFaultSimulatorController.class);

    private final OutboxFaultSimulator faults;
    private final OutboxRelay relay;

    public OutboxFaultSimulatorController(OutboxFaultSimulator faults, OutboxRelay relay) {
        this.faults = faults;
        this.relay = relay;
    }

    @PostMapping("/fault/{point}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void arm(@PathVariable String point) {
        faults.arm(parse(point));
        log.warn("Simulated outbox fault armed: {}", point);
    }

    @DeleteMapping("/fault/{point}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void disarm(@PathVariable String point) {
        faults.disarm(parse(point));
        log.info("Simulated outbox fault disarmed: {}", point);
    }

    @PostMapping("/relay/pause")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void pauseRelay() {
        relay.pauseRelay();
    }

    @DeleteMapping("/relay/pause")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void resumeRelay() {
        relay.resumeRelay();
    }

    private static OutboxFaultSimulator.FaultPoint parse(String point) {
        try {
            return OutboxFaultSimulator.FaultPoint.valueOf(
                    point.toUpperCase(Locale.ROOT).replace('-', '_'));
        } catch (IllegalArgumentException e) {
            throw new NotFoundException("Unknown fault point: " + point
                    + " (expected: after-order-save, after-publish, mid-transaction)");
        }
    }
}

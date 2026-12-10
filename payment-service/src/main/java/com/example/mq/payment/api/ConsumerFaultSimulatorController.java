package com.example.mq.payment.api;

import com.example.mq.payment.simulator.ConsumerFaultSimulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.util.Locale;

/**
 * Этап 6 (идемпотентность): учебные хуки для детерминированного сбоя
 * обработки OrderCreated (интеграционные тесты, ручное демо).
 *
 * <ul>
 *   <li>{@code POST /internal/simulator/fault/before-marker} — сбой между
 *       получением события и сохранением маркера eventId (one-shot);</li>
 *   <li>{@code POST /internal/simulator/fault/after-marker} — сбой между
 *       сохранением маркера и бизнес-операцией (one-shot);</li>
 *   <li>{@code DELETE ...} — снять сбой (на всякий случай).</li>
 * </ul>
 *
 * Сбой одноразовый: в первой попытке транзакция откатывается, in-memory
 * retry доставляет то же сообщение снова — и обработка проходит успешно.
 * Это и есть демонстрация «сбой в окне обработки не приводит ни к потере
 * события, ни к некорректному состоянию» (README «Этап 6»).
 */
@RestController
@RequestMapping("/internal/simulator")
public class ConsumerFaultSimulatorController {

    private static final Logger log = LoggerFactory.getLogger(ConsumerFaultSimulatorController.class);

    private final ConsumerFaultSimulator faults;

    public ConsumerFaultSimulatorController(ConsumerFaultSimulator faults) {
        this.faults = faults;
    }

    @PostMapping("/fault/{point}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void arm(@PathVariable String point) {
        faults.arm(parse(point));
        log.warn("Simulated consumer fault armed: {}", point);
    }

    @DeleteMapping("/fault/{point}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void disarm(@PathVariable String point) {
        faults.disarm(parse(point));
        log.info("Simulated consumer fault disarmed: {}", point);
    }

    private static ConsumerFaultSimulator.FaultPoint parse(String point) {
        try {
            return ConsumerFaultSimulator.FaultPoint.valueOf(
                    point.toUpperCase(Locale.ROOT).replace('-', '_'));
        } catch (IllegalArgumentException e) {
            throw new NotFoundException("Unknown fault point: " + point
                    + " (expected: before-marker, after-marker, after-publish)");
        }
    }
}

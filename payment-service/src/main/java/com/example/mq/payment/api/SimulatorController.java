package com.example.mq.payment.api;

import com.example.mq.payment.resilience.GatewayResilience;
import com.example.mq.payment.simulator.PaymentSimulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * Учебные хуки для детерминированных сбоев и ЗАМЕДЛЕНИЯ (тесты, ручное демо).
 * Аналог chaos-инженерии для «платёжного шлюза» (этап 3 — два режима,
 * этап 8E — медленный шлюз):
 *
 * <ul>
 *   <li>{@code /internal/simulator/fail-all} — шлюз временно недоступен
 *       ({@code TransientException} -> retry с backoff -> DLQ);</li>
 *   <li>{@code /internal/simulator/decline-all} — шлюз отклоняет платёж
 *       ({@code NonRetryableException} -> сразу DLQ, платёж FAILED);</li>
 *   <li><b>Этап 8E:</b> {@code /internal/simulator/slowdown?ms=2000} — шлюз
 *       медленный (каждый платёж занимает ms миллисекунд): медленный
 *       consumer, рост lag/глубины очереди, backpressure (см. README «Этап 8E»);</li>
 *   <li><b>Этап 14:</b> {@code /internal/simulator/state} показывает также
 *       состояние circuit breaker и rate limiter (защита зависимостей).</li>
 * </ul>
 */
@RestController
@RequestMapping("/internal/simulator")
public class SimulatorController {

    private static final Logger log = LoggerFactory.getLogger(SimulatorController.class);

    private final PaymentSimulator simulator;
    private final GatewayResilience resilience;

    public SimulatorController(PaymentSimulator simulator, GatewayResilience resilience) {
        this.simulator = simulator;
        this.resilience = resilience;
    }

    @PostMapping("/fail-all")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void failAll() {
        simulator.gatewayDown();
        log.warn("Simulator: GATEWAY DOWN — payments will throw TransientException from now on");
    }

    @DeleteMapping("/fail-all")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void clearFailAll() {
        simulator.clearGatewayDown();
        log.info("Simulator: gateway is back, payments will succeed");
    }

    @PostMapping("/decline-all")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void declineAll() {
        simulator.declineAll();
        log.warn("Simulator: ALL payments will be DECLINED (NonRetryableException) from now on");
    }

    @DeleteMapping("/decline-all")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void clearDeclineAll() {
        simulator.clearDeclineAll();
        log.info("Simulator: payments will no longer be declined");
    }

    // ==================== Этап 8E: медленный шлюз (backpressure) ====================

    /**
     * Включить искусственное замедление: каждый платёж будет занимать
     * {@code ms} миллисекунд (медленный consumer). Например:
     * {@code curl -X POST 'localhost:8081/internal/simulator/slowdown?ms=2000'}.
     */
    @PostMapping("/slowdown")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void slowDown(@RequestParam(defaultValue = "2000") long ms) {
        simulator.slowDown(ms);
    }

    /** Отключить замедление (шлюз снова мгновенный). */
    @DeleteMapping("/slowdown")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void clearSlowDown() {
        simulator.clearSlowDown();
    }

    /**
     * Текущее состояние симулятора и защит (для мониторинга и load-скрипта):
     * {@code {"gatewayDown":bool, "declineAll":bool, "gatewayDelayMs":n,
     *         "rateLimit":{"enabled":bool, "availableTokens":n},
     *         "circuitBreaker":{"enabled":bool, "state":"CLOSED", "rejected":n}}}
     */
    @GetMapping("/state")
    public ResponseEntity<Map<String, Object>> state() {
        return ResponseEntity.ok(Map.of(
                "gatewayDown", simulator.isGatewayDown(),
                "declineAll", simulator.isDeclineAll(),
                "gatewayDelayMs", simulator.gatewayDelayMs(),
                "rateLimit", Map.of(
                        "enabled", resilience.rateLimiter().isEnabled(),
                        "availableTokens", Math.round(resilience.rateLimiter().availableTokens())),
                "circuitBreaker", Map.of(
                        "enabled", resilience.circuitBreaker().isEnabled(),
                        "state", resilience.circuitBreaker().state().name(),
                        "rejected", resilience.circuitBreaker().rejectedCount())));
    }
}

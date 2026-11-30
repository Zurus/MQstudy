package com.example.mq.payment.api;

import com.example.mq.payment.simulator.PaymentSimulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/**
 * Учебные хуки для детерминированных сбоев (тесты, ручное демо).
 * Аналог chaos-инженерии для «платёжного шлюза» (этап 3 — два режима):
 *
 * <ul>
 *   <li>{@code /internal/simulator/fail-all} — шлюз временно недоступен
 *       ({@code TransientException} -> retry с backoff -> DLQ);</li>
 *   <li>{@code /internal/simulator/decline-all} — шлюз отклоняет платёж
 *       ({@code NonRetryableException} -> сразу DLQ, платёж FAILED).</li>
 * </ul>
 */
@RestController
@RequestMapping("/internal/simulator")
public class SimulatorController {

    private static final Logger log = LoggerFactory.getLogger(SimulatorController.class);

    private final PaymentSimulator simulator;

    public SimulatorController(PaymentSimulator simulator) {
        this.simulator = simulator;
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
}

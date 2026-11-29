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
 * Аналог chaos-инженерии для «платёжного шлюза».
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
        simulator.failAll();
        log.warn("Simulator: ALL payments will fail from now on");
    }

    @DeleteMapping("/fail-all")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void reset() {
        simulator.reset();
        log.info("Simulator: payments will succeed again");
    }
}

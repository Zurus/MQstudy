package com.example.mq.payment.service;

import com.example.mq.payment.domain.Payment;
import com.example.mq.payment.api.NotFoundException;
import com.example.mq.payment.persistence.PaymentRepository;
import com.example.mq.payment.simulator.PaymentSimulator;
import com.example.mq.common.PaymentRequest;
import com.example.mq.common.PaymentResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final PaymentRepository repository;
    private final PaymentSimulator simulator;
    private final PaymentMapper mapper;

    public PaymentService(PaymentRepository repository, PaymentSimulator simulator, PaymentMapper mapper) {
        this.repository = repository;
        this.simulator = simulator;
        this.mapper = mapper;
    }

    /**
     * Этап 1: платёж обрабатывается синхронно.
     * PENDING -> COMPLETED (успех) или PENDING -> FAILED (сбой шлюза).
     */
    @Transactional
    public PaymentResponse createPayment(PaymentRequest request) {
        Payment payment = repository.save(Payment.start(request.orderId(), request.amount()));
        if (simulator.shouldFail()) {
            log.warn("Simulated payment gateway failure for order {}", payment.getOrderId());
            payment.fail();
        } else {
            log.info("Payment for order {} accepted", payment.getOrderId());
            payment.complete();
        }
        return mapper.toResponse(payment);
    }

    @Transactional(readOnly = true)
    public PaymentResponse getPayment(UUID id) {
        return repository.findById(id)
                .map(mapper::toResponse)
                .orElseThrow(() -> new NotFoundException("Payment not found: " + id));
    }
}

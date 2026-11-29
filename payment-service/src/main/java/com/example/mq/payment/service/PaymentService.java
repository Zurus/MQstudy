package com.example.mq.payment.service;

import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.PaymentRequest;
import com.example.mq.common.PaymentResponse;
import com.example.mq.payment.api.NotFoundException;
import com.example.mq.payment.domain.Payment;
import com.example.mq.payment.events.PaymentEventPublisher;
import com.example.mq.payment.persistence.PaymentRepository;
import com.example.mq.payment.simulator.PaymentSimulator;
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
    private final PaymentEventPublisher paymentEvents;
    private final PaymentMapper mapper;

    public PaymentService(PaymentRepository repository, PaymentSimulator simulator,
                          PaymentEventPublisher paymentEvents, PaymentMapper mapper) {
        this.repository = repository;
        this.simulator = simulator;
        this.paymentEvents = paymentEvents;
        this.mapper = mapper;
    }

    /**
     * Обработка события OrderCreated (этап 2):
     * создаёт платёж PENDING, имитирует обработку шлюзом,
     * при успехе переводит в COMPLETED и публикует PaymentCompleted.
     *
     * Если по orderId платёж уже есть — событие игнорируется (предварительная
     * защита от повторов; полноценная идемпотентность — этап 3).
     */
    @Transactional
    public void handleOrderCreated(OrderCreatedEvent event) {
        if (repository.findByOrderId(event.orderId()).isPresent()) {
            log.warn("Duplicate OrderCreated for order {} (eventId={}, correlationId={}): "
                    + "payment already exists, skipping (not full idempotency yet)",
                    event.orderId(), event.eventId(), event.correlationId());
            return;
        }

        Payment payment = repository.save(Payment.start(event.orderId(), event.amount()));
        log.info("Payment {} created as PENDING for order {} (eventId={}, correlationId={})",
                payment.getId(), payment.getOrderId(), event.eventId(), event.correlationId());

        if (simulator.shouldFail()) {
            // Имитация сбоя платёжного шлюза.
            // Ограничение этапа 2: события PaymentFailed ещё нет, поэтому
            // заказ в order-service останется CREATED (заполним пробел на этапе 3).
            payment.fail();
            log.warn("Simulated payment gateway failure: payment {} for order {} is FAILED "
                    + "(eventId={}, correlationId={})",
                    payment.getId(), payment.getOrderId(), event.eventId(), event.correlationId());
            return;
        }

        payment.complete();
        log.info("Payment {} for order {} is COMPLETED (eventId={}, correlationId={})",
                payment.getId(), payment.getOrderId(), event.eventId(), event.correlationId());

        paymentEvents.publishPaymentCompleted(PaymentCompletedEvent.forPayment(
                payment.getId(), payment.getOrderId(), payment.getAmount(),
                event.correlationId()));
    }

    /**
     * Ручной REST-платёж (сохранён из этапа 1: удобен для ручного демо
     * и отдельного от событийного потока).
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

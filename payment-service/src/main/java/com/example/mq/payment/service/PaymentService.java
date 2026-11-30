package com.example.mq.payment.service;

import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.PaymentRequest;
import com.example.mq.common.PaymentResponse;
import com.example.mq.common.PaymentStatus;
import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.payment.api.NotFoundException;
import com.example.mq.payment.domain.Payment;
import com.example.mq.payment.events.PaymentEventPublisher;
import com.example.mq.payment.persistence.PaymentRepository;
import com.example.mq.payment.simulator.PaymentSimulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.UUID;

/**
 * Логика платежей (этап 3).
 *
 * handleOrderCreated — событийный путь. ВАЖНО: метод НЕ обёрнут в одну
 * транзакцию, каждая запись — своя транзакция (repository.save):
 * <ul>
 *   <li>платёж PENDING закоммичен ДО вызова «шлюза» — при transient-ошибке
 *       и retry он будет найден и обработан заново (не создаётся дубль);</li>
 *   <li>transient-ошибка → платёж остаётся PENDING, исключение уходит наверх
 *       (listener решит: retry-очередь или DLQ);</li>
 *   <li>non-retryable-ошибка → платёж FAILED (закоммичено), исключение —
 *       наверх (listener сразу направит сообщение в DLQ).</li>
 * </ul>
 */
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
     * Обработка события OrderCreated (этап 3: idempotent skip + reprocess).
     *
     * Повторная доставка того же события (redelivery после «падения» consumer'а
     * до ack, дубли из retry) не ломает состояние:
     * <ul>
     *   <li>есть платёж COMPLETED → игнор (идемпотентность: не создаём дубль,
     *       не публикуем второй PaymentCompleted);</li>
     *   <li>есть платёж FAILED → игнор (шлюз уже отклонил, повторять бессмысленно);</li>
     *   <li>есть платёж PENDING → повторная попытка обработки (раньше была
     *       transient-ошибка, шлюз мог уже «ожить»);</li>
     *   <li>платежа нет → создаём PENDING и обрабатываем.</li>
     * </ul>
     */
    public void handleOrderCreated(OrderCreatedEvent event) {
        Optional<Payment> existing = repository.findByOrderId(event.orderId());
        if (existing.isPresent()) {
            onDuplicateOrderCreated(existing.get(), event);
            return;
        }

        Payment payment = repository.save(Payment.start(event.orderId(), event.amount()));
        log.info("Payment {} created as PENDING for order {} (eventId={}, correlationId={})",
                payment.getId(), payment.getOrderId(), event.eventId(), event.correlationId());
        processGateway(payment, event);
    }

    private void onDuplicateOrderCreated(Payment payment, OrderCreatedEvent event) {
        if (payment.getStatus() == PaymentStatus.COMPLETED) {
            log.info("Duplicate OrderCreated for order {} (eventId={}, correlationId={}): "
                    + "payment {} already COMPLETED — idempotent skip, no re-publish",
                    event.orderId(), event.eventId(), event.correlationId(), payment.getId());
            return;
        }
        if (payment.getStatus() == PaymentStatus.FAILED) {
            log.info("Duplicate OrderCreated for order {} (eventId={}, correlationId={}): "
                    + "payment {} already FAILED (declined) — skip, no re-publish",
                    event.orderId(), event.eventId(), event.correlationId(), payment.getId());
            return;
        }
        // PENDING: ранняя попытка не завершилась (transient-ошибка) — пробуем снова
        log.info("Reprocessing PENDING payment {} for order {} (eventId={}, correlationId={}) "
                        + "— transient retry",
                payment.getId(), event.orderId(), event.eventId(), event.correlationId());
        processGateway(payment, event);
    }

    /**
     * Вызов «шлюза» + запись результата + публикация PaymentCompleted.
     * Транзакция НЕ нужна: каждый save — отдельная транзакция (см. класс).
     */
    private void processGateway(Payment payment, OrderCreatedEvent event) {
        try {
            simulator.process();
        } catch (TransientException e) {
            // Платёж остаётся PENDING: retry найдёт его и попробует снова.
            log.warn("Transient gateway error: payment {} for order {} stays PENDING "
                            + "(eventId={}, correlationId={}): {} — event will be retried",
                    payment.getId(), payment.getOrderId(), event.eventId(),
                    event.correlationId(), e.getMessage());
            throw e;
        } catch (NonRetryableException e) {
            payment.fail();
            repository.save(payment);
            log.warn("Payment {} for order {} is FAILED (non-retryable, eventId={}, correlationId={}): {} "
                            + "— event will go to DLQ",
                    payment.getId(), payment.getOrderId(), event.eventId(),
                    event.correlationId(), e.getMessage());
            throw e;
        }

        payment.complete();
        repository.save(payment);
        log.info("Payment {} for order {} is COMPLETED (eventId={}, correlationId={})",
                payment.getId(), payment.getOrderId(), event.eventId(), event.correlationId());

        paymentEvents.publishPaymentCompleted(PaymentCompletedEvent.forPayment(
                payment.getId(), payment.getOrderId(), payment.getAmount(),
                event.correlationId()));
    }

    /**
     * Ручной REST-платёж (сохранён из этапа 1: удобен для ручного демо
     * и отдельный от событийного потока). Для REST retry-очереди нет:
     * любой сбой шлюза → платёж FAILED в ответе (клиент может повторить сам).
     */
    @Transactional
    public PaymentResponse createPayment(PaymentRequest request) {
        Payment payment = repository.save(Payment.start(request.orderId(), request.amount()));
        try {
            simulator.process();
            payment.complete();
            log.info("Payment {} for order {} accepted (REST)", payment.getId(), payment.getOrderId());
        } catch (NonRetryableException e) {
            payment.fail();
            log.warn("REST payment {} for order {} declined: {}",
                    payment.getId(), payment.getOrderId(), e.getMessage());
        } catch (TransientException e) {
            payment.fail();
            log.warn("REST payment {} for order {} failed (gateway unavailable, caller may retry via HTTP): {}",
                    payment.getId(), payment.getOrderId(), e.getMessage());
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

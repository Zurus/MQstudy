package com.example.mq.payment.service;

import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.PaymentRequest;
import com.example.mq.common.PaymentResponse;
import com.example.mq.common.PaymentStatus;
import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.payment.api.NotFoundException;
import com.example.mq.payment.domain.Payment;
import com.example.mq.payment.persistence.PaymentRepository;
import com.example.mq.payment.simulator.PaymentSimulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.UUID;

/**
 * Логика платежей (этап 3; этап 5 — Kafka-путь).
 *
 * Событийный путь (этап 5): {@link #processOrderCreated(OrderCreatedEvent)}
 * — обработка БЕЗ публикации (создаёт/находит платёж, вызывает «шлюз»,
 * завершает платёж). Публикацию PaymentCompleted делает ВНЕШНИЙ вызывающий —
 * транспорт решает сам слушатель:
 * <ul>
 *   <li>RabbitMQ-путь (этапы 3-4): OrderCreatedListener →
 *       PaymentEventPublisher (topic + fanout);</li>
 *   <li>Kafka-путь (этап 5): KafkaOrderCreatedListener →
 *       KafkaPaymentEventPublisher (topic payments.events, key=orderId).</li>
 * </ul>
 *
 * ВАЖНО: процессинг НЕ обёрнут в одну транзакцию, каждая запись — своя
 * транзакция (repository.save): платёж PENDING закоммичен ДО вызова «шлюза»
 * — при transient-ошибке и retry он будет найден и обработан заново
 * (не создаётся дубль).
 */
@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final PaymentRepository repository;
    private final PaymentSimulator simulator;
    private final PaymentMapper mapper;

    public PaymentService(PaymentRepository repository, PaymentSimulator simulator,
                          PaymentMapper mapper) {
        this.repository = repository;
        this.simulator = simulator;
        this.mapper = mapper;
    }

    /**
     * Обработка события OrderCreated БЕЗ публикации (этап 5) — idempotent
     * skip + reprocess (семантика этапа 3 сохранена):
     * <ul>
     *   <li>есть платёж COMPLETED → игнор (идемпотентность: не создаём дубль,
     *       не публикуем второй PaymentCompleted);</li>
     *   <li>есть платёж FAILED → игнор (шлюз уже отклонил, повторять бессмысленно);</li>
     *   <li>есть платёж PENDING → повторная попытка обработки (раньше была
     *       transient-ошибка, шлюз мог уже «ожить»);</li>
     *   <li>платежа нет → создаём PENDING и обрабатываем.</li>
     * </ul>
     *
     * @return COMPLETED платёж, если эта обработка завершила платёж
     *         (т.е. PaymentCompleted нужно опубликовать), или null при
     *         идемпотентном skip
     * @throws TransientException шлюз временно недоступен — платёж остаётся PENDING
     * @throws NonRetryableException шлюз отклонил — платёж FAILED
     */
    public Payment processOrderCreated(OrderCreatedEvent event) {
        Optional<Payment> existing = repository.findByOrderId(event.orderId());
        if (existing.isPresent()) {
            Payment payment = existing.get();
            if (payment.getStatus() == PaymentStatus.COMPLETED) {
                log.info("Duplicate OrderCreated for order {} (eventId={}, correlationId={}): "
                                + "payment {} already COMPLETED — idempotent skip, no re-publish",
                        event.orderId(), event.eventId(), event.correlationId(), payment.getId());
                return null;
            }
            if (payment.getStatus() == PaymentStatus.FAILED) {
                log.info("Duplicate OrderCreated for order {} (eventId={}, correlationId={}): "
                                + "payment {} already FAILED (declined) — skip, no re-publish",
                        event.orderId(), event.eventId(), event.correlationId(), payment.getId());
                return null;
            }
            // PENDING: ранняя попытка не завершилась (transient-ошибка) — пробуем снова
            log.info("Reprocessing PENDING payment {} for order {} (eventId={}, correlationId={}) "
                            + "— transient retry",
                    payment.getId(), payment.getOrderId(), event.eventId(), event.correlationId());
            return completeGateway(payment, event);
        }

        Payment payment = repository.save(Payment.start(event.orderId(), event.amount()));
        log.info("Payment {} created as PENDING for order {} (eventId={}, correlationId={})",
                payment.getId(), payment.getOrderId(), event.eventId(), event.correlationId());
        return completeGateway(payment, event);
    }

    /**
     * Вызов «шлюза» + запись результата (без публикации: куда отправлять
     * PaymentCompleted — решает вызывающий, RabbitMQ-путь или Kafka-путь).
     * Транзакция НЕ нужна: каждый save — отдельная транзакция (см. класс).
     */
    private Payment completeGateway(Payment payment, OrderCreatedEvent event) {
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
        return payment;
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

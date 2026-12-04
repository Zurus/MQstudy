package com.example.mq.payment.service;

import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.PaymentRequest;
import com.example.mq.common.PaymentResponse;
import com.example.mq.common.PaymentStatus;
import com.example.mq.common.errors.NonRetryableException;
import com.example.mq.common.errors.TransientException;
import com.example.mq.payment.api.NotFoundException;
import com.example.mq.payment.domain.Payment;
import com.example.mq.payment.domain.ProcessedOrderEvent;
import com.example.mq.payment.persistence.PaymentRepository;
import com.example.mq.payment.persistence.ProcessedOrderEventRepository;
import com.example.mq.payment.simulator.ConsumerFaultSimulator;
import com.example.mq.payment.simulator.PaymentSimulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.interceptor.TransactionAspectSupport;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.Optional;
import java.util.UUID;

/**
 * Обработка платежей (этап 3, этап 5 — событийный путь; этап 6 — идемпотентность).
 *
 * <p>{@code processOrderCreated} — обработка события OrderCreated
 * <b>без публикации</b>: вызывающий (RabbitMQ- или Kafka-listener) сам
 * публикует PaymentCompleted по возвращённому платёжу. Это сохраняет
 * транспортно-независимую логику сервиса (и идемпотентность — для обоих
 * транспортов сразу).
 *
 * <p><b>Этап 6 — идемпотентность.</b> Вся обработка — маркер eventId +
 * бизнес-операция — в ОДНОЙ транзакции:
 * <ul>
 *   <li>маркер вставляется ДО бизнес-операции: unique-ограничение на
 *       eventId разрешает конкурентную гонку двух одинаковых доставок
 *       до вызова платёжного шлюза (шлюз вызывается один раз);</li>
 *   <li>дубликат (redelivery того же eventId) логируется и не
 *       перерабатывается: ни второго Payment, ни второго PaymentCompleted;</li>
 *   <li>{@code noRollbackFor = NonRetryableException}: отклонение шлюзом
 *       (FAILED + маркер) ЗАКОММИЧИТСЯ — listener направит сообщение в DLT;</li>
 *   <li>любой другой сбой (transient) откатывает всю транзакцию: ни
 *       платёжа, ни маркера не остаётся — redelivery обработает событие
 *       с нуля (нет ни потери, ни некорректного состояния).</li>
 * </ul>
 *
 * <p>Unique-ограничение на payments.order_id — «бизнес-уровень» защиты:
 * даже для события с НОВЫМ eventId (повторная отправка OrderCreated тем же
 * заказом) второго Payment на один order_id БД не даст создать.
 * Три уровня идемпотентности (consumer / business / DB-constraint)
 * разбираются в README «Этап 6».
 */
@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final PaymentRepository repository;
    private final PaymentSimulator simulator;
    private final ProcessedOrderEventRepository processedOrderEvents;
    private final ConsumerFaultSimulator faultSimulator;
    private final PaymentMapper mapper;

    public PaymentService(PaymentRepository repository,
                          PaymentSimulator simulator,
                          ProcessedOrderEventRepository processedOrderEvents,
                          ConsumerFaultSimulator faultSimulator,
                          PaymentMapper mapper) {
        this.repository = repository;
        this.simulator = simulator;
        this.processedOrderEvents = processedOrderEvents;
        this.faultSimulator = faultSimulator;
        this.mapper = mapper;
    }

    /**
     * Обработка события OrderCreated (RabbitMQ- или Kafka-listener):
     * создаём/добрабатываем платёж, ходим в «шлюз», возвращаем платёж
     * (или null — идемпотентный skip). Публикацию PaymentCompleted делает
     * вызывающий listener.
     *
     * <p>Возвращаем {@code null}, когда повторять нечего (eventId уже
     * обработан, либо платёж по этому order_id уже COMPLETED/FAILED):
     * дубль не создаём и PaymentCompleted повторно не публикуем.
     *
     * <p>Исключения: {@link TransientException} — шлюз временно недоступен
     * (listener: retry с backoff, затем DLT; транзакция откатится —
     * ни платёжа, ни маркера в БД не останется);
     * {@link NonRetryableException} — шлюз отклонил платёж (listener: сразу
     * DLT; FAILED + маркер закоммитятся — см. noRollbackFor).
     *
     * <p><b>Идемпотентность (этап 6):</b> проверка и вставка маркера
     * eventId + бизнес-операция в ОДНОЙ транзакции; конкурентные дубли
     * разрешает unique-ограничение на event_id (и на payments.order_id).
     * См. README «Этап 6».
     */
    @Transactional(noRollbackFor = NonRetryableException.class)
    public Payment processOrderCreated(OrderCreatedEvent event) {
        // 1) Быстрая проверка дубликата (типичный случай: redelivery после commit)
        if (processedOrderEvents.existsByEventId(event.eventId())) {
            log.info("DUPLICATE OrderCreated (eventId={}, orderId={}, correlationId={}): "
                    + "already processed — skipping (no second Payment, no re-publish)",
                    event.eventId(), event.orderId(), event.correlationId());
            return null;
        }

        // 2) Маркер eventId — в той же транзакции, что и бизнес-операция.
        //    Вставляем ДО бизнес-операции, чтобы unique-ограничение на
        //    event_id разрешило конкурентную гонку до вызова шлюза.
        //    flush() обязателен: eventId — назначаемый @Id, без явного flush
        //    Hibernate выполнил бы INSERT только на commit — и unique-конфликт
        //    всплыл бы уже после метода (на коммите), а не здесь, внутри.
        faultSimulator.trip(ConsumerFaultSimulator.FaultPoint.BEFORE_MARKER);
        ProcessedOrderEvent marker = ProcessedOrderEvent.of(event);
        try {
            processedOrderEvents.save(marker);
            processedOrderEvents.flush();
        } catch (DataIntegrityViolationException e) {
            markRollbackOnly();
            log.info("DUPLICATE OrderCreated (eventId={}, orderId={}, correlationId={}): "
                            + "concurrent duplicate lost the race on unique(event_id) — skipping",
                    event.eventId(), event.orderId(), event.correlationId());
            return null;
        }
        faultSimulator.trip(ConsumerFaultSimulator.FaultPoint.AFTER_MARKER);

        // 3) Бизнес-операция (в той же транзакции, что и маркер)
        Optional<Payment> existing = repository.findByOrderId(event.orderId());
        Payment payment;
        if (existing.isPresent()) {
            payment = existing.get();
            fillMarkerPaymentId(marker, payment);
            if (payment.getStatus() == PaymentStatus.COMPLETED) {
                log.info("Payment {} for order {} is already COMPLETED — idempotent skip, no re-publish.",
                        payment.getId(), payment.getOrderId());
                return null;
            }
            if (payment.getStatus() == PaymentStatus.FAILED) {
                log.info("Payment {} for order {} is already FAILED — idempotent skip, no re-publish.",
                        payment.getId(), payment.getOrderId());
                return null;
            }
            // PENDING: остаточная строка до этапа 6 (ранний PENDING
            // закоммичивался отдельно) или ручная — добираем тот же платёж.
            log.info("Payment {} for order {} is PENDING — reprocessing same payment (not creating a duplicate).",
                    payment.getId(), payment.getOrderId());
        } else {
            try {
                payment = repository.save(Payment.start(event.orderId(), event.amount()));
                // flush(): INSERT платежа тоже немедленно — unique(order_id)
                // разрешает конкурентную гонку «новый eventId, тот же orderId»
                // ещё до вызова шлюза (а не на коммите, после метода).
                repository.flush();
            } catch (DataIntegrityViolationException e) {
                markRollbackOnly();
                log.info("OrderCreated (eventId={}, orderId={}, correlationId={}): "
                                + "concurrent transaction already created the payment (unique(order_id)) — skipping",
                        event.eventId(), event.orderId(), event.correlationId());
                return null;
            }
            fillMarkerPaymentId(marker, payment);
        }

        Payment result = completeGateway(payment);
        log.info("OrderCreated (eventId={}, orderId={}, correlationId={}) processed: "
                        + "payment {} -> {}.",
                event.eventId(), event.orderId(), event.correlationId(),
                result.getId(), result.getStatus());
        return result;
    }

    /**
     * Этап 8 (saga): обработка события OrderCancelled — КОМПЕНСИРУЮЩЕЕ
     * действие. Возврат средств: платёж COMPLETED -> REFUNDED.
     *
     * <p>Сценарий: order-service получил InventoryFailed, перевёл заказ
     * в CANCELLING и опубликовал OrderCancelled. Мы возвращаем клиенту
     * деньги, и listener публикует PaymentRefunded — order-service по
     * нему переведёт заказ в CANCELLED (компенсация завершена).
     *
     * <p>Идемпотентность (этап 6, та же механика, та же таблица):
     * <ul>
     *   <li>маркер eventId (processed_order_events, unique event_id) в той
     *       же транзакции, что и refund: дубликат OrderCancelled (redelivery)
     *       НЕ возвращает деньги второй раз;</li>
     *   <li>защита по статусу платежа: уже REFUNDED / PENDING / FAILED /
     *       «платежа нет» — no-op (повторные события без побочных эффектов);</li>
     *   <li>сбой (transient) откатывает транзакцию целиком: ни REFUNDED, ни
     *       маркера — redelivery повторит компенсацию с нуля (не потеряна).</li>
     * </ul>
     *
     * @return платёж с статусом REFUNDED (listener опубликует PaymentRefunded)
     *         или null — возвращать нечего (idempotent skip / платежа нет).
     */
    @Transactional
    public Payment handleOrderCancelled(OrderCancelledEvent event) {
        if (processedOrderEvents.existsByEventId(event.eventId())) {
            log.info("DUPLICATE OrderCancelled (eventId={}, orderId={}, correlationId={}): "
                    + "refund already processed — skipping (no second refund)",
                    event.eventId(), event.orderId(), event.correlationId());
            return null;
        }

        faultSimulator.trip(ConsumerFaultSimulator.FaultPoint.REFUND_BEFORE_MARKER);
        ProcessedOrderEvent marker = ProcessedOrderEvent.of(event.eventId(), event.orderId());
        try {
            processedOrderEvents.save(marker);
            processedOrderEvents.flush();
        } catch (DataIntegrityViolationException e) {
            markRollbackOnly();
            log.info("DUPLICATE OrderCancelled (eventId={}, orderId={}, correlationId={}): "
                            + "concurrent duplicate lost the race on unique(event_id) — skipping",
                    event.eventId(), event.orderId(), event.correlationId());
            return null;
        }
        faultSimulator.trip(ConsumerFaultSimulator.FaultPoint.REFUND_AFTER_MARKER);

        Payment payment = repository.findByOrderId(event.orderId()).orElse(null);
        if (payment == null) {
            // Отмена до оплаты (ручная, этап 4): платить нечего — no-op.
            log.info("OrderCancelled (eventId={}, orderId={}, correlationId={}): no payment "
                    + "exists — nothing to refund.",
                    event.eventId(), event.orderId(), event.correlationId());
            return null;
        }
        if (payment.getStatus() != PaymentStatus.COMPLETED) {
            log.info("OrderCancelled (eventId={}, orderId={}, correlationId={}): payment {} "
                            + "is {} — no refund needed (idempotent skip).",
                    event.eventId(), event.orderId(), event.correlationId(),
                    payment.getId(), payment.getStatus());
            return null;
        }

        payment.refund();
        Payment saved = repository.save(payment);
        fillMarkerPaymentId(marker, saved);
        log.info("OrderCancelled (eventId={}, orderId={}, correlationId={}): compensation — "
                        + "payment {} COMPLETED -> REFUNDED.",
                event.eventId(), event.orderId(), event.correlationId(), saved.getId());
        return saved;
    }

    /**
     * Обработка ручного REST-запроса на создание платежа (этап 1).
     *
     * <p>Исход в ответе, а не в исключениях: у REST нет retry-очереди,
     * поэтому ЛЮБОЙ сбой шлюза -> платёж FAILED, клиент получает 201
     * с FAILED и может просто повторить запрос.
     */
    public PaymentResponse createPayment(PaymentRequest request) {
        Payment payment = repository.save(Payment.start(request.orderId(), request.amount()));
        log.info("Manual payment {} created for order {} via REST.", payment.getId(), payment.getOrderId());

        try {
            simulator.process();
            payment.complete();
        } catch (TransientException | NonRetryableException e) {
            payment.fail();
            log.warn("Manual payment {} for order {} failed at gateway: {}.",
                    payment.getId(), payment.getOrderId(), e.getMessage());
        }

        return mapper.toResponse(repository.save(payment));
    }

    @Transactional(readOnly = true)
    public PaymentResponse getPayment(UUID paymentId) {
        Payment payment = repository.findById(paymentId)
                .orElseThrow(() -> new NotFoundException("Payment not found: " + paymentId));
        return mapper.toResponse(payment);
    }

    /**
     * Ходим в «шлюз» (симулятор) и переводим платёж в COMPLETED/FAILED
     * (событийный путь). Возвращает платёж с финальным статусом.
     *
     * <p>{@link TransientException} — шлюз временно недоступен: платёж
     * остаётся PENDING, сбой уходит наверх (listener решит: retry/DLT).
     * Этап 6: транзакция целиком откатится — ни PENDING-строки, ни маркера
     * не останется, redelivery обработает событие с нуля.
     *
     * <p>{@link NonRetryableException} — шлюз отклонил платёж: платёж
     * FAILED, сбой уходит наверх (listener: DLT). Этап 6: FAILED + маркер
     * закоммитятся (noRollbackFor на processOrderCreated).
     */
    private Payment completeGateway(Payment payment) {
        try {
            // «Платёжный шлюз»: может временно упасть (transient) или отклонить (non-retryable)
            simulator.process();
            payment.complete();
        } catch (TransientException e) {
            // Платёж остаётся PENDING; повторный save не делаем —
            // listener повторит доставку, processing начнётся заново.
            log.warn("Payment {} for order {}: payment gateway temporarily unavailable ({}).",
                    payment.getId(), payment.getOrderId(), e.getMessage());
            throw e;
        } catch (NonRetryableException e) {
            // Отклонение — перманентно: платёж FAILED (коммитится вместе
            // с маркером eventId — noRollbackFor), ошибка уходит наверх.
            payment.fail();
            log.warn("Payment {} for order {} DECLINED by gateway: {}.",
                    payment.getId(), payment.getOrderId(), e.getMessage());
        }

        Payment saved = repository.save(payment);
        if (saved.getStatus() == PaymentStatus.FAILED) {
            throw new NonRetryableException(
                    "Payment " + saved.getId() + " for order " + saved.getOrderId()
                            + " declined by payment gateway");
        }
        return saved;
    }

    /**
     * Пометить транзакцию на откат после unique_violation (конкурентный
     * дубликат eventId / платёжа). Вне транзакции (unit-тесты) — ничего
     * не делаем.
     */
    private static void markRollbackOnly() {
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            TransactionAspectSupport.currentTransactionStatus().setRollbackOnly();
        }
    }

    /**
     * Маркер уже вставлен в текущую транзакцию — дописываем payment_id
     * (та же транзакция, UPDATE до момента commit).
     */
    private void fillMarkerPaymentId(ProcessedOrderEvent marker, Payment payment) {
        marker.setPaymentId(payment.getId());
        processedOrderEvents.save(marker);
    }
}

package com.example.mq.order.service;

import com.example.mq.common.InventoryFailedEvent;
import com.example.mq.common.InventoryReservedEvent;
import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderConfirmedEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderFailedEvent;
import com.example.mq.common.OrderPaidEvent;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.PaymentRefundedEvent;
import com.example.mq.order.api.ConflictException;
import com.example.mq.order.api.CreateOrderRequest;
import com.example.mq.order.api.NotFoundException;
import com.example.mq.order.api.OrderResponse;
import com.example.mq.order.domain.Order;
import com.example.mq.order.domain.OrderStatus;
import com.example.mq.order.domain.ProcessedPaymentEvent;
import com.example.mq.order.domain.ProcessedSagaEvent;
import com.example.mq.order.events.OrderEventPublisher;
import com.example.mq.order.persistence.OrderRepository;
import com.example.mq.order.persistence.ProcessedPaymentEventRepository;
import com.example.mq.order.persistence.ProcessedSagaEventRepository;
import com.example.mq.order.simulator.ConsumerFaultSimulator;
import com.example.mq.order.simulator.OutboxFaultSimulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.interceptor.TransactionAspectSupport;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

/**
 * Бизнес-логика заказа (этапы 2-8).
 *
 * <ul>
 *   <li>создание: сохранение CREATED + OrderCreated (этап 2; с этапа 7
 *       (Kafka-режим) событие пишется в outbox в той же транзакции);</li>
 *   <li>оплата: PaymentCompleted -> CREATED -> PAID + OrderPaid (этап 4,
 *       идемпотентно по eventId с этапа 6);</li>
 *   <li>этап 8 (saga, хореография):
 *       <ul>
 *         <li>InventoryReserved -> PAID -> CONFIRMED (успешный сценарий);</li>
 *         <li>InventoryFailed -> PAID -> CANCELLING + OrderCancelled
 *             (ИНЦИАЦИЯ компенсации — вернуть платёж);</li>
 *         <li>PaymentRefunded -> CANCELLING -> CANCELLED (компенсация
 *             завершена);</li>
 *         <li>InventoryFailed на CREATED (сбой до оплаты) -> FAILED
 *             (компенсация не нужна — платить нечего).</li>
 *       </ul></li>
 *   <li>отмена (REST, этап 4): CREATED -> CANCELLED + OrderCancelled.</li>
 * </ul>
 */
@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository repository;
    private final OrderEventPublisher orderEvents;
    private final ProcessedPaymentEventRepository processedPaymentEvents;
    private final ProcessedSagaEventRepository processedSagaEvents;
    private final ConsumerFaultSimulator faultSimulator;
    private final OutboxFaultSimulator outboxFaultSimulator;
    private final OrderMapper mapper;
    /** Этап 10: метрики компенсаций (mq.saga.compensations). */
    private final com.example.mq.common.metrics.SagaMetrics sagaMetrics;

    public OrderService(OrderRepository repository,
                        OrderEventPublisher orderEvents,
                        ProcessedPaymentEventRepository processedPaymentEvents,
                        ProcessedSagaEventRepository processedSagaEvents,
                        ConsumerFaultSimulator faultSimulator,
                        OutboxFaultSimulator outboxFaultSimulator,
                        OrderMapper mapper,
                        com.example.mq.common.metrics.SagaMetrics sagaMetrics) {
        this.repository = repository;
        this.orderEvents = orderEvents;
        this.processedPaymentEvents = processedPaymentEvents;
        this.processedSagaEvents = processedSagaEvents;
        this.faultSimulator = faultSimulator;
        this.outboxFaultSimulator = outboxFaultSimulator;
        this.mapper = mapper;
        this.sagaMetrics = sagaMetrics;
    }

    /**
     * Создание заказа: сохраняем CREATED и публикуем OrderCreated
     * (event = факт создания, а не «заказ в статусе»).
     *
     * <p>Этап 8: в OrderCreated попадают productId/quantity — payment-service
     * перенесёт их в PaymentCompleted, и inventory-service зарезервирует
     * именно этот товар.
     *
     * <p>Этап 7 (Kafka-режим): «публикация» = запись события в таблицу
     * outbox в ЭТОЙ транзакции. В брокер ходит relay (OutboxRelay).
     */
    @Transactional
    public OrderResponse createOrder(CreateOrderRequest request, String correlationIdHeader) {
        String correlationId = (correlationIdHeader != null && !correlationIdHeader.isBlank())
                ? correlationIdHeader
                : UUID.randomUUID().toString();

        Order order = Order.create(request.customerId(), request.amount(),
                request.productId(), request.quantity(), correlationId);
        order = repository.save(order);
        // Учебное окно сбоя (этап 7, тесты/демо): «краш» после сохранения
        // заказа, до записи outbox — в той же транзакции. Откат: ни заказа,
        // ни outbox-записи (атомарность — см. README «Этап 7»).
        outboxFaultSimulator.trip(OutboxFaultSimulator.FaultPoint.AFTER_ORDER_SAVE);
        log.info("Order {} created for customer {} (product={}, qty={}, correlationId={}).",
                order.getId(), order.getCustomerId(), order.getProductId(),
                order.getQuantity(), correlationId);

        orderEvents.publishOrderCreated(OrderCreatedEvent.forOrder(
                order.getId(), order.getCustomerId(), order.getAmount(),
                order.getProductId(), order.getQuantity(), correlationId));

        return mapper.toResponse(order);
    }

    /**
     * Обработка события PaymentCompleted: CREATED -> PAID + OrderPaid.
     * Идемпотентность по eventId (этап 6) — см. README «Этап 6».
     */
    @Transactional
    public void handlePaymentCompleted(PaymentCompletedEvent event) {
        if (processedPaymentEvents.existsByEventId(event.eventId())) {
            log.info("DUPLICATE PaymentCompleted (eventId={}, orderId={}, paymentId={}, correlationId={}): "
                    + "already processed — skipping (no state change, no OrderPaid)",
                    event.eventId(), event.orderId(), event.paymentId(), event.correlationId());
            return;
        }

        faultSimulator.trip(ConsumerFaultSimulator.FaultPoint.BEFORE_MARKER);
        try {
            processedPaymentEvents.save(ProcessedPaymentEvent.of(event));
            processedPaymentEvents.flush();
        } catch (DataIntegrityViolationException e) {
            markRollbackOnly();
            log.info("DUPLICATE PaymentCompleted (eventId={}, orderId={}, paymentId={}, correlationId={}): "
                    + "concurrent duplicate lost the race on unique(event_id) — skipping",
                    event.eventId(), event.orderId(), event.paymentId(), event.correlationId());
            return;
        }
        faultSimulator.trip(ConsumerFaultSimulator.FaultPoint.AFTER_MARKER);

        Order order = repository.findById(event.orderId()).orElse(null);
        if (order == null) {
            log.warn("PaymentCompleted for unknown order {} (eventId={}, paymentId={}, correlationId={}) "
                            + "— event logged and ack'ed (no state change, no OrderPaid).",
                    event.orderId(), event.eventId(), event.paymentId(), event.correlationId());
            return;
        }
        if (order.getStatus() != OrderStatus.CREATED) {
            log.info("PaymentCompleted (eventId={}) for order {} with status {} — ignoring "
                            + "(only CREATED can be paid; no OrderPaid).",
                    event.eventId(), order.getId(), order.getStatus());
            return;
        }

        order.markPaid();
        repository.save(order);
        log.info("Order {} marked PAID (paymentId={}, correlationId={}).",
                order.getId(), event.paymentId(), event.correlationId());
        // публикация в той же транзакции, что и смена статуса и маркер
        // (этап 6/7: outbox в Kafka-режиме, Rabbit в Rabbit-режиме)
        orderEvents.publishOrderPaid(OrderPaidEvent.forOrder(
                order.getId(), order.getAmount(), event.correlationId()));
    }

    // ==================== Этап 8: saga (хореография) ====================

    /**
     * Событие InventoryReserved (успешный сценарий): PAID -> CONFIRMED.
     *
     * <p>Только PAID: это означает, что и платёж завершён, и товар
     * зарезервирован — saga завершена. Заказы в другом статусе
     * (например, уже CANCELLING/CONFIRMED) — ignore: повторная доставка
     * не создаёт побочных эффектов. Идемпотентность — по eventId
     * (маркер processed_saga_events, этап 6-механика).
     */
    @Transactional
    public void handleInventoryReserved(InventoryReservedEvent event) {
        if (saveSagaMarker(event.eventId(), "INVENTORY_RESERVED", event.orderId())) {
            return; // дубликат — уже обработано
        }

        Order order = repository.findById(event.orderId()).orElse(null);
        if (order == null) {
            log.warn("InventoryReserved for unknown order {} (eventId={}, correlationId={}) "
                            + "— event logged and ack'ed (no state change).",
                    event.orderId(), event.eventId(), event.correlationId());
            return;
        }
        if (order.getStatus() != OrderStatus.PAID) {
            log.info("InventoryReserved (eventId={}) for order {} with status {} — ignoring "
                            + "(only PAID can be confirmed).",
                    event.eventId(), order.getId(), order.getStatus());
            return;
        }

        order.markConfirmed();
        repository.save(order);
        // Этап 8D: новый тип события (OrderConfirmed, v1) — фиксация
        // happy path в event-ленте (аудит/аналитика); старые consumer'ы
        // его не знают и безопасно игнорируют (UNKNOWN_EVENT_TYPE).
        orderEvents.publishOrderConfirmed(OrderConfirmedEvent.forOrder(
                order.getId(), event.correlationId()));
        log.info("Order {} CONFIRMED (saga happy path complete: payment + inventory "
                        + "reserved). correlationId={}",
                order.getId(), event.correlationId());
    }

    /**
     * Событие InventoryFailed (сбойный сценарий): ИНЦИАЦИЯ компенсации.
     *
     * <ul>
     *   <li>PAID -> CANCELLING + публикация OrderCancelled — компенсирующее
     *       действие: payment-service вернёт средства (COMPLETED -> REFUNDED)
     *       и опубликует PaymentRefunded;</li>
     *   <li>CREATED -> FAILED + OrderFailed — сбой ДО оплаты: возвращать
     *       нечего, компенсирующее действие не нужно;</li>
     *   <li>остальные статусы (CANCELLING/CANCELLED/CONFIRMED/FAILED) —
     *       ignore: повтор InventoryFailed не запускает ВТОРУЮ компенсацию
     *       (защита двухуровневая: маркер eventId + guard по статусу).</li>
     * </ul>
     */
    @Transactional
    public void handleInventoryFailed(InventoryFailedEvent event) {
        if (saveSagaMarkerWithReason(event.eventId(), "INVENTORY_FAILED", event.orderId(),
                event.reason())) {
            return; // дубликат — компенсация уже запущена (или не нужна)
        }

        Order order = repository.findById(event.orderId()).orElse(null);
        if (order == null) {
            log.warn("InventoryFailed for unknown order {} (eventId={}, correlationId={}) "
                            + "— event logged and ack'ed (no state change).",
                    event.orderId(), event.eventId(), event.correlationId());
            return;
        }

        if (order.getStatus() == OrderStatus.PAID) {
            order.markCancelling();
            repository.save(order);
            // Компенсирующее действие: вернуть платёж. Публикация в той же
            // транзакции, что и CANCELLING + маркер: OrderCancelled
            // «не потеряется» при крахе (outbox/Rabbit) и не уйдёт дважды
            // (маркер eventId с причиной — см. saveSagaMarkerWithReason выше).
            orderEvents.publishOrderCancelled(OrderCancelledEvent.forOrder(
                    order.getId(), event.correlationId()));
            // Этап 10: компенсация запущена — видно в метриках (phase=initiated)
            if (sagaMetrics != null) {
                sagaMetrics.recordInitiated(event.reason());
            }
            log.info("Order {} CANCELLING: compensation INITIATED (OrderCancelled published, "
                            + "reason: {}). correlationId={}",
                    order.getId(), event.reason(), event.correlationId());
        } else if (order.getStatus() == OrderStatus.CREATED) {
            // Сбой до оплаты: платить нечего, компенсация платежа не нужна
            order.markFailed();
            repository.save(order);
            orderEvents.publishOrderFailed(OrderFailedEvent.forOrder(
                    order.getId(), event.reason(), event.correlationId()));
            log.info("Order {} FAILED (saga failed before payment; no compensation needed, "
                            + "reason: {}). correlationId={}",
                    order.getId(), event.reason(), event.correlationId());
        } else {
            log.info("InventoryFailed (eventId={}) for order {} with status {} — ignoring "
                            + "(no second compensation).",
                    event.eventId(), order.getId(), order.getStatus());
        }
    }

    /**
     * Событие PaymentRefunded (завершение компенсации):
     * CANCELLING -> CANCELLED.
     *
     * <p>Платёж возвращён — saga в сбойном сценарии завершена. Другой
     * статус — ignore (повтор PaymentRefunded не создаёт побочных эффектов:
     * ни новых событий, ни изменения состояния).
     */
    @Transactional
    public void handlePaymentRefunded(PaymentRefundedEvent event) {
        if (saveSagaMarker(event.eventId(), "PAYMENT_REFUNDED", event.orderId())) {
            return; // дубликат — уже обработано
        }

        Order order = repository.findById(event.orderId()).orElse(null);
        if (order == null) {
            log.warn("PaymentRefunded for unknown order {} (eventId={}, paymentId={}, correlationId={}) "
                            + "— event logged and ack'ed (no state change).",
                    event.orderId(), event.eventId(), event.paymentId(), event.correlationId());
            return;
        }
        if (order.getStatus() != OrderStatus.CANCELLING) {
            log.info("PaymentRefunded (eventId={}) for order {} with status {} — ignoring "
                            + "(only CANCELLING can be cancelled by refund).",
                    event.eventId(), order.getId(), order.getStatus());
            return;
        }

        order.markCancelled();
        repository.save(order);
        // Этап 10: компенсация завершена — видно в метриках (phase=completed)
        // с той же причиной, что была у начальной (из маркера INVENTORY_FAILED)
        if (sagaMetrics != null) {
            sagaMetrics.recordCompleted(compensationReasonOf(event.orderId()));
        }
        log.info("Order {} CANCELLED: payment refund confirmed — compensation complete. "
                        + "correlationId={}",
                order.getId(), event.correlationId());
    }

    /**
     * Маркер saga-события eventId в той же транзакции, что и бизнес-операция.
     *
     * @return true — дубликат (событие уже обработано; ничего не делать).
     */
    private boolean saveSagaMarker(UUID eventId, String eventType, UUID orderId) {
        return saveSagaMarkerWithReason(eventId, eventType, orderId, null);
    }

    /** Этап 10: маркер с причиной (INVENTORY_FAILED -> reason сбоя). */
    private boolean saveSagaMarkerWithReason(UUID eventId, String eventType, UUID orderId,
                                             String reason) {
        if (processedSagaEvents.existsByEventId(eventId)) {
            log.info("DUPLICATE saga event (type={}, eventId={}, orderId={}): already processed "
                    + "— skipping (no state change, no re-publish).",
                    eventType, eventId, orderId);
            return true;
        }
        try {
            processedSagaEvents.save(ProcessedSagaEvent.of(eventId, eventType, orderId, reason));
            processedSagaEvents.flush();
            return false;
        } catch (DataIntegrityViolationException e) {
            // конкурентная гонка двух доставок: проигравший откатывается
            markRollbackOnly();
            log.info("DUPLICATE saga event (type={}, eventId={}, orderId={}): concurrent duplicate "
                    + "lost the race on unique(event_id) — skipping.",
                    eventType, eventId, orderId);
            return true;
        }
    }

    // ==================== Этап 10: причина компенсации (метрики) ====================

    /**
     * Причина начальной saga-компенсации по заказу: подтягивается из
     * маркера INVENTORY_FAILED (заполняется при запуске компенсации).
     *
     * <p>Нужно, чтобы метрика mq.saga.compensations{phase=completed} несла
     * тот же reason, что {phase=initiated}: тогда initiated(reason) −
     * completed(reason) — точный счётчик «висящих» компенсаций по причинам
     * (GET /internal/recovery, компонент "saga"). Не найдено — null
     * (recordCompleted нормализует в "unknown").
     */
    private String compensationReasonOf(UUID orderId) {
        return processedSagaEvents
                .findByOrderIdAndEventTypeOrderByProcessedAtDesc(orderId, "INVENTORY_FAILED")
                .stream()
                .map(ProcessedSagaEvent::getReason)
                .filter(java.util.Objects::nonNull)
                .findFirst()
                .orElse(null);
    }

    // ==================== Отмена заказа (REST, этап 4) ====================

    /**
     * Отмена заказа (этап 4): CREATED -> CANCELLED + OrderCancelled.
     *
     * <p>Идемпотентен: повторный вызов для уже отменённого заказа — no-op.
     * Заказ в любом другом статусе (PAID/CANCELLING/CONFIRMED/FAILED) — 409:
     * оплаченный заказ отменяется ТОЛЬКО через saga-компенсацию (этап 8).
     */
    @Transactional
    public OrderResponse cancelOrder(UUID orderId) {
        Order order = repository.findById(orderId)
                .orElseThrow(() -> new NotFoundException("Order not found: " + orderId));

        if (order.getStatus() == OrderStatus.CANCELLED) {
            log.info("Cancel requested for order {} already CANCELLED — idempotent no-op.", orderId);
            return mapper.toResponse(order);
        }
        if (order.getStatus() != OrderStatus.CREATED) {
            throw new ConflictException("Order " + orderId + " is " + order.getStatus()
                    + " and cannot be cancelled via REST (paid orders are compensated "
                    + "by the saga, stage 8)");
        }

        order.markCancelled();
        repository.save(order);
        log.info("Order {} cancelled (correlationId={}).", order.getId(), order.getCorrelationId());

        orderEvents.publishOrderCancelled(OrderCancelledEvent.forOrder(
                order.getId(), order.getCorrelationId()));

        return mapper.toResponse(order);
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrder(UUID orderId) {
        Order order = repository.findById(orderId)
                .orElseThrow(() -> new NotFoundException("Order not found: " + orderId));
        return mapper.toResponse(order);
    }

    @Transactional(readOnly = true)
    public List<OrderResponse> listOrders() {
        return repository.findAllByOrderByCreatedAtDesc().stream()
                .map(mapper::toResponse)
                .toList();
    }

    /**
     * Пометить транзакцию на откат после unique_violation (конкурентный
     * дубликат eventId). Вне транзакции (unit-тесты) — ничего не делаем.
     */
    private static void markRollbackOnly() {
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            TransactionAspectSupport.currentTransactionStatus().setRollbackOnly();
        }
    }
}

package com.example.mq.order.service;

import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderPaidEvent;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.order.api.ConflictException;
import com.example.mq.order.api.CreateOrderRequest;
import com.example.mq.order.api.NotFoundException;
import com.example.mq.order.api.OrderResponse;
import com.example.mq.order.domain.Order;
import com.example.mq.order.domain.OrderStatus;
import com.example.mq.order.domain.ProcessedPaymentEvent;
import com.example.mq.order.events.OrderEventPublisher;
import com.example.mq.order.persistence.OrderRepository;
import com.example.mq.order.persistence.ProcessedPaymentEventRepository;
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
 * Бизнес-логика заказа (этапы 2-6):
 *
 * <ul>
 *   <li>создание: сохранение CREATED + публикация OrderCreated (этап 2);
 *       с этапа 7 (Kafka-режим) событие пишется в outbox в той же
 *       транзакции, в брокер ходит relay;</li>
 *   <li>оплата: обработка PaymentCompleted -> CREATED -> PAID + OrderPaid
 *       (этап 4; с этапа 6 — идемпотентно по eventId);</li>
 *   <li>отмена: CREATED -> CANCELLED + OrderCancelled (этап 4).</li>
 * </ul>
 */
@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository repository;
    private final OrderEventPublisher orderEvents;
    private final ProcessedPaymentEventRepository processedPaymentEvents;
    private final ConsumerFaultSimulator faultSimulator;
    private final OutboxFaultSimulator outboxFaultSimulator;
    private final OrderMapper mapper;

    public OrderService(OrderRepository repository,
                        OrderEventPublisher orderEvents,
                        ProcessedPaymentEventRepository processedPaymentEvents,
                        ConsumerFaultSimulator faultSimulator,
                        OutboxFaultSimulator outboxFaultSimulator,
                        OrderMapper mapper) {
        this.repository = repository;
        this.orderEvents = orderEvents;
        this.processedPaymentEvents = processedPaymentEvents;
        this.faultSimulator = faultSimulator;
        this.outboxFaultSimulator = outboxFaultSimulator;
        this.mapper = mapper;
    }

    /**
     * Создание заказа: сохраняем CREATED и публикуем OrderCreated
     * (event = факт создания, а не «заказ в статусе»).
     *
     * <p>Этап 7 (Kafka-режим): «публикация» = запись события в таблицу
     * outbox в ЭТОЙ транзакции (OutboxOrderEventPublisher). Заказ и
     * outbox-запись закоммичатся вместе — dual write «заказ в БД, события
     * нет» (и наоборот) невозможен. В брокер ходит relay (OutboxRelay).
     * RabbitMQ-режим (дефолт) — подтверждённая публикация (этап 3):
     * неподтверждённая публикация -> EventPublishException -> 500.
     *
     * <p>correlationId берём из заголовка X-Correlation-Id; если клиент не
     * передал — генерируем новый. Один и тот же id затем пройдёт через
     * все события сценария (OrderCreated -> PaymentCompleted -> OrderPaid).
     */
    @Transactional
    public OrderResponse createOrder(CreateOrderRequest request, String correlationIdHeader) {
        String correlationId = (correlationIdHeader != null && !correlationIdHeader.isBlank())
                ? correlationIdHeader
                : UUID.randomUUID().toString();

        Order order = Order.create(request.customerId(), request.amount(), correlationId);
        order = repository.save(order);
        // Учебное окно сбоя (этап 7, тесты/демо): «краш» после сохранения
        // заказа, до записи outbox — в той же транзакции. Откат: ни заказа,
        // ни outbox-записи (атомарность — см. README «Этап 7»).
        outboxFaultSimulator.trip(OutboxFaultSimulator.FaultPoint.AFTER_ORDER_SAVE);
        log.info("Order {} created for customer {} (correlationId={}).",
                order.getId(), order.getCustomerId(), correlationId);

        orderEvents.publishOrderCreated(OrderCreatedEvent.forOrder(
                order.getId(), order.getCustomerId(), order.getAmount(), correlationId));

        return mapper.toResponse(order);
    }

    /**
     * Обработка события PaymentCompleted (RabbitMQ- или Kafka-listener):
     * CREATED -> PAID + публикация OrderPaid (notification + audit).
     *
     * <p><b>Этап 6 — идемпотентность.</b> Каждое eventId обрабатывается
     * ровно один раз. Маркер (unique-ограничение на eventId) и бизнес-
     * операция (CREATED -> PAID + OrderPaid) выполняются в ОДНОЙ транзакции:
     * либо оба закоммичатся, либо ни одно. Окна «обработал, но маркер не
     * сохранил» и «маркер сохранил, но не обработал» не существуют —
     * крах в любой момент = полный откат = событие будет переработано
     * целиком при следующей доставке.
     *
     * <p>Дубликат (Kafka at-least-once доставляет одно и то же событие
     * повторно) логируется и НЕ перерабатывается. Защита двухуровневая:
     * <ol>
     *   <li>проверка existsByEventId() — типичный случай (redelivery после
     *       commit), без исключения;</li>
     *   <li>unique-ограничение — конкурентный случай: две доставки одного
     *       eventId обрабатываются параллельно; транзакция, вставившая
     *       маркер первой, побеждает, проигравший получает
     *       unique_violation и откатывается без побочных эффектов.</li>
     * </ol>
     * См. README «Этап 6».
     */
    @Transactional
    public void handlePaymentCompleted(PaymentCompletedEvent event) {
        // 1) Быстрая проверка дубликата (типичный случай: redelivery после commit)
        if (processedPaymentEvents.existsByEventId(event.eventId())) {
            log.info("DUPLICATE PaymentCompleted (eventId={}, orderId={}, paymentId={}, correlationId={}): "
                    + "already processed — skipping (no state change, no OrderPaid)",
                    event.eventId(), event.orderId(), event.paymentId(), event.correlationId());
            return;
        }

        // 2) Маркер eventId — в той же транзакции, что и бизнес-операция.
        //    Unique-ограничение на event_id разрешает конкурентную гонку.
        //    flush() обязателен: eventId — назначаемый @Id, без явного flush
        //    Hibernate выполнил бы INSERT только на commit — и unique-конфликт
        //    всплыл бы уже после метода (на коммите), а не здесь, внутри.
        //    INSERT маркера должен попасть в БД ДО бизнес-операции.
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

        // 3) Бизнес-операция (в той же транзакции, что и маркер)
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
        // событие публикует listener? НЕТ: публикация здесь — в той же
        // транзакции, что и смена статуса и маркер (см. README «Этап 6»)
        orderEvents.publishOrderPaid(OrderPaidEvent.forOrder(
                order.getId(), order.getAmount(), event.correlationId()));
    }

    /**
     * Отмена заказа (этап 4): CREATED -> CANCELLED + OrderCancelled.
     *
     * <p>Идемпотентен: повторный вызов для уже отменённого заказа — no-op
     * (состояние не меняется, событие не публикуется повторно).
     * Отмена оплаченного (PAID) или неизвестного заказа — 409 / 404.
     *
     * <p>publisher confirms (этап 3): неподтверждённая публикация
     * OrderCancelled -> EventPublishException -> 500, статус заказа
     * остаётся прежним (явное расхождение, не молчаливая потеря).
     */
    @Transactional
    public OrderResponse cancelOrder(UUID orderId) {
        Order order = repository.findById(orderId)
                .orElseThrow(() -> new NotFoundException("Order not found: " + orderId));

        if (order.getStatus() == OrderStatus.CANCELLED) {
            log.info("Cancel requested for order {} already CANCELLED — idempotent no-op.", orderId);
            return mapper.toResponse(order);
        }
        if (order.getStatus() == OrderStatus.PAID) {
            throw new ConflictException("Order " + orderId + " is " + order.getStatus()
                    + " and cannot be cancelled");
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

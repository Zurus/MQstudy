package com.example.mq.order.service;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.example.mq.common.EventContracts;
import com.example.mq.common.InventoryFailedEvent;
import com.example.mq.common.InventoryReservedEvent;
import com.example.mq.common.OrderCancelledEvent;
import com.example.mq.common.OrderConfirmedEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.OrderFailedEvent;
import com.example.mq.common.OrderPaidEvent;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.common.PaymentRefundedEvent;
import com.example.mq.common.errors.EventPublishException;
import com.example.mq.common.errors.TransientException;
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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit-тесты OrderService (этапы 2-8): создание заказа + публикация
 * OrderCreated, обработка PaymentCompleted (CREATED -> PAID + OrderPaid),
 * отмена заказа (CREATED -> CANCELLED + OrderCancelled) и saga-хореография
 * этапа 8 (InventoryReserved -> CONFIRMED, InventoryFailed -> компенсация,
 * PaymentRefunded -> CANCELLED, идемпотентность дублей).
 */
@ExtendWith(MockitoExtension.class)
class OrderServiceTest {

    @Mock
    private OrderRepository repository;

    @Mock
    private OrderEventPublisher orderEvents;

    @Mock
    private ProcessedPaymentEventRepository processedPaymentEvents;

    @Mock
    private ProcessedSagaEventRepository processedSagaEvents;

    private ConsumerFaultSimulator faultSimulator;
    private OutboxFaultSimulator outboxFaultSimulator;

    private OrderService service;

    private final UUID orderId = UUID.randomUUID();
    private final BigDecimal amount = new BigDecimal("150.00");

    @BeforeEach
    void setUp() {
        faultSimulator = new ConsumerFaultSimulator();
        outboxFaultSimulator = new OutboxFaultSimulator();
        service = new OrderService(repository, orderEvents, processedPaymentEvents,
                processedSagaEvents, faultSimulator, outboxFaultSimulator, new OrderMapper(),
                new com.example.mq.common.metrics.SagaMetrics(
                        new io.micrometer.core.instrument.simple.SimpleMeterRegistry(),
                        "order-service"));
    }

    private PaymentCompletedEvent paymentCompleted(UUID id) {
        return PaymentCompletedEvent.forPayment(UUID.randomUUID(), id, amount, "corr-1");
    }

    @Test
    void createOrder_shouldSaveCreatedAndPublishOrderCreated() {
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        OrderResponse response = service.createOrder(
                new CreateOrderRequest("customer-1", amount), "corr-1");

        // заказ сохраняется со статусом CREATED, ответ возвращается сразу (асинхронный поток)
        assertThat(response.status()).isEqualTo(OrderStatus.CREATED);
        assertThat(response.customerId()).isEqualTo("customer-1");
        assertThat(response.amount()).isEqualByComparingTo(amount);

        // и публикуется событие OrderCreated со всеми полями контракта
        ArgumentCaptor<OrderCreatedEvent> captor = ArgumentCaptor.forClass(OrderCreatedEvent.class);
        verify(orderEvents).publishOrderCreated(captor.capture());
        OrderCreatedEvent event = captor.getValue();
        assertThat(event.eventId()).isNotNull();
        assertThat(event.orderId()).isEqualTo(response.id());
        assertThat(event.customerId()).isEqualTo("customer-1");
        assertThat(event.amount()).isEqualByComparingTo(amount);
        assertThat(event.occurredAt()).isNotNull();
        assertThat(event.correlationId()).isEqualTo("corr-1");
        // Этап 8D/12: событие несёт ТЕКУЩУЮ версию схемы из контракта
        // (этап 12: v4 — добавлен опциональный discountCode; createOrder
        // его пока не использует — поле в payload просто отсутствует).
        assertThat(event.eventVersion())
                .isEqualTo(EventContracts.ORDER_CREATED.currentVersion());
    }

    @Test
    void createOrder_whenNoCorrelationIdHeader_shouldGenerateNew() {
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        service.createOrder(new CreateOrderRequest("customer-1", amount), null);

        ArgumentCaptor<OrderCreatedEvent> captor = ArgumentCaptor.forClass(OrderCreatedEvent.class);
        verify(orderEvents).publishOrderCreated(captor.capture());
        // correlationId из заголовка не пришёл -> сгенерирован новый, не пустой
        assertThat(captor.getValue().correlationId()).isNotBlank();
    }

    @Test
    void createOrder_whenBlankCorrelationIdHeader_shouldGenerateNew() {
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        service.createOrder(new CreateOrderRequest("customer-1", amount), "   ");

        ArgumentCaptor<OrderCreatedEvent> captor = ArgumentCaptor.forClass(OrderCreatedEvent.class);
        verify(orderEvents).publishOrderCreated(captor.capture());
        assertThat(captor.getValue().correlationId()).isNotBlank();
    }

    @Test
    void createOrder_whenBrokerDoesNotConfirm_shouldPropagateAndOrderStaysCreated() {
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));
        doThrow(new EventPublishException("OrderCreated not confirmed by broker"))
                .when(orderEvents).publishOrderCreated(any());

        // publisher confirms: публикация не подтверждена -> событие не считается
        // доставленным, сбой идёт наверх (REST получит 500)
        assertThatThrownBy(() -> service.createOrder(
                new CreateOrderRequest("customer-1", amount), "corr-1"))
                .isInstanceOf(EventPublishException.class);

        // учебный эффект без outbox (Rabbit-режим): заказ закоммичен CREATED,
        // а события в брокере нет (расхождение БД и MQ; в Kafka-режиме с
        // этапа 7 это окно закрывает outbox — см. README «Этап 7»)
        ArgumentCaptor<Order> captor = ArgumentCaptor.forClass(Order.class);
        verify(repository).save(captor.capture());
        assertThat(captor.getValue().getStatus()).isEqualTo(OrderStatus.CREATED);
    }

    @Test
    void createOrder_faultAfterOrderSave_shouldThrowTransientBeforeOutboxWrite() {
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));
        outboxFaultSimulator.arm(OutboxFaultSimulator.FaultPoint.AFTER_ORDER_SAVE);

        // Этап 7 (outbox): «краш» после сохранения заказа, до записи события
        // в outbox — в той же транзакции. Откат: заказ НЕ закоммичен и в
        // outbox-«публикатор» событие не попало (двойной разъезд БД/событие
        // невозможен; в Rabbit-режиме этот сбой тоже откатывает транзакцию —
        // заказ не остаётся «без события»).
        assertThatThrownBy(() -> service.createOrder(
                new CreateOrderRequest("customer-1", amount), "corr-1"))
                .isInstanceOf(TransientException.class);
        verify(orderEvents, never()).publishOrderCreated(any());

        // one-shot: следующий вызов проходит — сбой сам снялся
        service.createOrder(new CreateOrderRequest("customer-1", amount), "corr-2");
        verify(orderEvents, times(1)).publishOrderCreated(any());
    }

    @Test
    void handlePaymentCompleted_whenOrderCreated_shouldMarkPaidAndPublishOrderPaid() {
        Order order = Order.create("customer-1", amount);
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        service.handlePaymentCompleted(paymentCompleted(order.getId()));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.PAID);
        verify(repository).save(order);

        // этап 4: переход в PAID публикует OrderPaid (notification + audit)
        ArgumentCaptor<OrderPaidEvent> captor = ArgumentCaptor.forClass(OrderPaidEvent.class);
        verify(orderEvents).publishOrderPaid(captor.capture());
        OrderPaidEvent paid = captor.getValue();
        assertThat(paid.orderId()).isEqualTo(order.getId());
        assertThat(paid.amount()).isEqualByComparingTo(amount);
        assertThat(paid.correlationId()).isEqualTo("corr-1");
    }

    @Test
    void handlePaymentCompleted_whenOrderMissing_shouldNotThrow() {
        when(repository.findById(any(UUID.class))).thenReturn(Optional.empty());

        // неизвестный заказ: событие логируется и просто ack'ится (DLQ — этап 3)
        service.handlePaymentCompleted(paymentCompleted(UUID.randomUUID()));

        verify(repository, never()).save(any(Order.class));
        verify(orderEvents, never()).publishOrderPaid(any());
    }

    @Test
    void handlePaymentCompleted_whenOrderAlreadyPaid_shouldIgnoreAndNotPublishOrderPaid() {
        Order order = Order.create("customer-1", amount);
        order.markPaid();
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));

        service.handlePaymentCompleted(paymentCompleted(order.getId()));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.PAID);
        verify(repository, never()).save(any(Order.class));
        // идемпотентность: повтор PaymentCompleted не публикует второй OrderPaid
        verify(orderEvents, never()).publishOrderPaid(any());
    }

    // ---------- идемпотентность (этап 6: маркер eventId) ----------

    @Test
    void handlePaymentCompleted_duplicateEventId_shouldSkipAndLogDuplicate() {
        PaymentCompletedEvent event = paymentCompleted(orderId);
        when(processedPaymentEvents.existsByEventId(event.eventId())).thenReturn(true);

        Logger logger = (Logger) LoggerFactory.getLogger(OrderService.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            service.handlePaymentCompleted(event);
        } finally {
            logger.detachAppender(appender);
        }

        // без изменения состояния, без OrderPaid, без нового маркера
        verify(repository, never()).findById(any());
        verify(repository, never()).save(any(Order.class));
        verify(orderEvents, never()).publishOrderPaid(any());
        verify(processedPaymentEvents, never()).save(any(ProcessedPaymentEvent.class));

        // дубликат залогирован (требование этапа 6)
        assertThat(appender.list)
                .anySatisfy(e -> assertThat(e.getFormattedMessage()).contains("DUPLICATE PaymentCompleted"));
    }

    @Test
    void handlePaymentCompleted_concurrentDuplicate_uniqueViolation_shouldSkipWithoutSideEffects() {
        PaymentCompletedEvent event = paymentCompleted(orderId);
        when(processedPaymentEvents.save(any(ProcessedPaymentEvent.class)))
                .thenThrow(new DataIntegrityViolationException(
                        "duplicate key value violates unique constraint"));

        // параллельная доставка того же eventId «проиграла гонку» —
        // без исключения наружу и без побочных эффектов
        service.handlePaymentCompleted(event);

        verify(repository, never()).findById(any());
        verify(repository, never()).save(any(Order.class));
        verify(orderEvents, never()).publishOrderPaid(any());
    }

    @Test
    void handlePaymentCompleted_faultBeforeMarker_shouldThrowTransientAndOneShotRecovers() {
        Order order = Order.create("customer-1", amount);
        PaymentCompletedEvent event = paymentCompleted(order.getId());
        faultSimulator.arm(ConsumerFaultSimulator.FaultPoint.BEFORE_MARKER);

        // сбой «между получением события и сохранением маркера»:
        // транзакция откатывается, бизнес-операция не выполнена
        assertThatThrownBy(() -> service.handlePaymentCompleted(event))
                .isInstanceOf(TransientException.class);
        verify(repository, never()).findById(any());
        verify(orderEvents, never()).publishOrderPaid(any());

        // one-shot: следующая доставка (in-memory retry) обрабатывается штатно
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));
        service.handlePaymentCompleted(event);

        assertThat(order.getStatus()).isEqualTo(OrderStatus.PAID);
        verify(orderEvents).publishOrderPaid(any());
    }

    @Test
    void handlePaymentCompleted_faultAfterMarker_shouldThrowTransientWithoutBusinessOperation() {
        Order order = Order.create("customer-1", amount);
        PaymentCompletedEvent event = paymentCompleted(order.getId());
        faultSimulator.arm(ConsumerFaultSimulator.FaultPoint.AFTER_MARKER);

        // сбой «между сохранением маркера и бизнес-операцией»: маркер
        // вставлялся, но не закоммичен (вся транзакция откатывается),
        // бизнес-операция не выполнена — некорректного состояния нет
        assertThatThrownBy(() -> service.handlePaymentCompleted(event))
                .isInstanceOf(TransientException.class);
        verify(processedPaymentEvents).save(any(ProcessedPaymentEvent.class));
        verify(repository, never()).save(any(Order.class));
        verify(orderEvents, never()).publishOrderPaid(any());
    }

    // ---------- отмена заказа (этап 4) ----------

    @Test
    void cancelOrder_whenCreated_shouldCancelAndPublishOrderCancelled() {
        Order order = Order.create("customer-1", amount, "corr-cancel-1");
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        OrderResponse response = service.cancelOrder(order.getId());

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
        assertThat(response.status()).isEqualTo(OrderStatus.CANCELLED);

        // событие OrderCancelled уходит с тем же correlationId, что и OrderCreated
        ArgumentCaptor<OrderCancelledEvent> captor =
                ArgumentCaptor.forClass(OrderCancelledEvent.class);
        verify(orderEvents).publishOrderCancelled(captor.capture());
        assertThat(captor.getValue().orderId()).isEqualTo(order.getId());
        assertThat(captor.getValue().correlationId()).isEqualTo("corr-cancel-1");
    }

    @Test
    void cancelOrder_whenAlreadyCancelled_shouldBeIdempotentNoOp() {
        Order order = Order.create("customer-1", amount, "corr-cancel-2");
        order.markCancelled();
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));

        OrderResponse response = service.cancelOrder(order.getId());

        assertThat(response.status()).isEqualTo(OrderStatus.CANCELLED);
        verify(repository, never()).save(any(Order.class));
        verify(orderEvents, never()).publishOrderCancelled(any());
    }

    @Test
    void cancelOrder_whenPaid_shouldThrowConflict() {
        Order order = Order.create("customer-1", amount);
        order.markPaid();
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));

        assertThatThrownBy(() -> service.cancelOrder(order.getId()))
                .isInstanceOf(ConflictException.class)
                .hasMessageContaining("PAID");

        verify(orderEvents, never()).publishOrderCancelled(any());
    }

    @Test
    void cancelOrder_whenUnknown_shouldThrowNotFound() {
        when(repository.findById(any(UUID.class))).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.cancelOrder(UUID.randomUUID()))
                .isInstanceOf(NotFoundException.class);
    }

    @Test
    void getOrder_whenExists_shouldReturn() {
        Order order = Order.create("customer-1", amount);
        order.markPaid();
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));

        OrderResponse response = service.getOrder(order.getId());

        assertThat(response.status()).isEqualTo(OrderStatus.PAID);
    }

    @Test
    void getOrder_whenMissing_shouldThrowNotFound() {
        when(repository.findById(any(UUID.class))).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.getOrder(UUID.randomUUID()))
                .isInstanceOf(NotFoundException.class)
                .hasMessageContaining("Order not found");
    }

    @Test
    void listOrders_shouldMapAll() {
        Order first = Order.create("customer-1", amount);
        Order second = Order.create("customer-2", amount);
        when(repository.findAllByOrderByCreatedAtDesc()).thenReturn(List.of(first, second));

        List<OrderResponse> response = service.listOrders();

        assertThat(response).hasSize(2);
        assertThat(response).extracting(OrderResponse::customerId)
                .containsExactly("customer-1", "customer-2");
    }

    // ---------- Этап 8: saga (хореография) ----------

    private InventoryReservedEvent inventoryReserved(UUID id) {
        return InventoryReservedEvent.forOrder(id, "product-1", 1, "corr-saga");
    }

    private InventoryFailedEvent inventoryFailed(UUID id) {
        return InventoryFailedEvent.forOrder(id, "out of stock", "corr-saga");
    }

    private PaymentRefundedEvent paymentRefunded(UUID id) {
        return PaymentRefundedEvent.forRefund(UUID.randomUUID(), id, amount, "corr-saga");
    }

    @Test
    void handleInventoryReserved_whenOrderPaid_shouldConfirm() {
        Order order = Order.create("customer-1", amount);
        order.markPaid();
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        service.handleInventoryReserved(inventoryReserved(order.getId()));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CONFIRMED);
        verify(repository).save(order);
        // Этап 8D: happy path фиксируется НОВЫМ типом события (OrderConfirmed, v1);
        // старые consumer'ы его не знают и безопасно игнорируют
        ArgumentCaptor<OrderConfirmedEvent> captor = ArgumentCaptor.forClass(OrderConfirmedEvent.class);
        verify(orderEvents).publishOrderConfirmed(captor.capture());
        OrderConfirmedEvent confirmed = captor.getValue();
        assertThat(confirmed.orderId()).isEqualTo(order.getId());
        assertThat(confirmed.eventVersion()).isEqualTo(1);
        assertThat(confirmed.correlationId()).isEqualTo("corr-saga");
        verifyNoOtherEventsPublished();
    }

    @Test
    void handleInventoryReserved_whenOrderNotPaid_shouldIgnore() {
        // CREATED: платёж ещё не завершён — CONFIRMED преждевременен
        Order order = Order.create("customer-1", amount);
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));

        service.handleInventoryReserved(inventoryReserved(order.getId()));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CREATED);
        verify(repository, never()).save(any(Order.class));
        verifyNoEventsPublished();
    }

    @Test
    void handleInventoryReserved_whenOrderMissing_shouldNotThrow() {
        when(repository.findById(any(UUID.class))).thenReturn(Optional.empty());

        service.handleInventoryReserved(inventoryReserved(UUID.randomUUID()));

        verify(repository, never()).save(any(Order.class));
        verifyNoEventsPublished();
    }

    @Test
    void handleInventoryReserved_duplicateEventId_shouldBeNoOp() {
        InventoryReservedEvent event = inventoryReserved(orderId);
        when(processedSagaEvents.existsByEventId(event.eventId())).thenReturn(true);

        service.handleInventoryReserved(event);

        verify(repository, never()).findById(any());
        verify(repository, never()).save(any(Order.class));
        verifyNoEventsPublished();
    }

    @Test
    void handleInventoryFailed_whenOrderPaid_shouldStartCompensationAndPublishOrderCancelled() {
        Order order = Order.create("customer-1", amount);
        order.markPaid();
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        service.handleInventoryFailed(inventoryFailed(order.getId()));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLING);
        // компенсирующее действие инициировано: payment-service получит
        // OrderCancelled и вернёт платёж
        ArgumentCaptor<OrderCancelledEvent> captor =
                ArgumentCaptor.forClass(OrderCancelledEvent.class);
        verify(orderEvents).publishOrderCancelled(captor.capture());
        assertThat(captor.getValue().orderId()).isEqualTo(order.getId());
        assertThat(captor.getValue().correlationId()).isEqualTo("corr-saga");
    }

    @Test
    void handleInventoryFailed_whenOrderCreated_shouldFailWithoutCompensation() {
        // сбой ДО оплаты: возвращать нечего — FAILED, OrderFailed,
        // OrderCancelled НЕ публикуется (компенсация платежа не нужна)
        Order order = Order.create("customer-1", amount);
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        service.handleInventoryFailed(inventoryFailed(order.getId()));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.FAILED);
        ArgumentCaptor<OrderFailedEvent> captor =
                ArgumentCaptor.forClass(OrderFailedEvent.class);
        verify(orderEvents).publishOrderFailed(captor.capture());
        assertThat(captor.getValue().orderId()).isEqualTo(order.getId());
        assertThat(captor.getValue().reason()).contains("out of stock");
        verify(orderEvents, never()).publishOrderCancelled(any());
    }

    @Test
    void handleInventoryFailed_duplicateEventId_shouldNotStartSecondCompensation() {
        InventoryFailedEvent event = inventoryFailed(orderId);
        when(processedSagaEvents.existsByEventId(event.eventId())).thenReturn(true);

        service.handleInventoryFailed(event);

        // дубль InventoryFailed (redelivery Kafka) — компенсация уже запущена
        // первой доставкой: без второго OrderCancelled, без смены статуса
        verify(repository, never()).findById(any());
        verify(repository, never()).save(any(Order.class));
        verifyNoEventsPublished();
    }

    @Test
    void handleInventoryFailed_whenOrderAlreadyCancelling_shouldIgnoreByStatusGuard() {
        // двухуровневая защита: eventId-маркер не подошёл (другое событие),
        // но статус уже CANCELLING — вторая компенсация не запускается
        Order order = Order.create("customer-1", amount);
        order.markPaid();
        order.markCancelling();
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));

        service.handleInventoryFailed(inventoryFailed(order.getId()));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLING);
        verify(repository, never()).save(any(Order.class));
        verify(orderEvents, never()).publishOrderCancelled(any());
        verify(orderEvents, never()).publishOrderFailed(any());
    }

    @Test
    void handlePaymentRefunded_whenOrderCancelling_shouldCancelOrder() {
        Order order = Order.create("customer-1", amount);
        order.markPaid();
        order.markCancelling();
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        service.handlePaymentRefunded(paymentRefunded(order.getId()));

        // платёж возвращён — компенсация завершена, saga в сбойном сценарии окончена
        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
        verify(repository).save(order);
        verifyNoEventsPublished();
    }

    /**
     * Этап 10: метрики saga-компенсаций (mq.saga.compensations).
     * Фаза initiated и completed несут ОДИНАКОВЫЙ reason (из маркера
     * INVENTORY_FAILED в processed_saga_events.reason): по нему считается
     * «висящая» компенсация — initiated(reason) − completed(reason).
     */
    @Test
    void sagaCompensation_metrics_carrySameReasonInBothPhases() {
        io.micrometer.core.instrument.simple.SimpleMeterRegistry registry =
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        OrderService svc = new OrderService(repository, orderEvents, processedPaymentEvents,
                processedSagaEvents, faultSimulator, outboxFaultSimulator, new OrderMapper(),
                new com.example.mq.common.metrics.SagaMetrics(registry, "order-service"));

        UUID id = UUID.randomUUID();
        Order order = Order.create("customer-1", amount);
        order.markPaid();
        when(repository.findById(id)).thenReturn(Optional.of(order));
        when(processedSagaEvents.existsByEventId(any())).thenReturn(false);
        when(processedSagaEvents.save(any(ProcessedSagaEvent.class)))
                .thenAnswer(inv -> inv.getArgument(0));
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        // компенсация запущена: PAID -> CANCELLING + OrderCancelled
        InventoryFailedEvent event = inventoryFailed(id);
        svc.handleInventoryFailed(event);
        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLING);
        verify(orderEvents).publishOrderCancelled(any());

        // маркер INVENTORY_FAILED хранит причину события — из него
        // completed подтягивает reason (та же, что в initiated)
        when(processedSagaEvents.findByOrderIdAndEventTypeOrderByProcessedAtDesc(
                        id, "INVENTORY_FAILED"))
                .thenReturn(List.of(ProcessedSagaEvent.of(
                        event.eventId(), "INVENTORY_FAILED", id, event.reason())));

        // компенсация завершена: CANCELLING -> CANCELLED (PaymentRefunded)
        svc.handlePaymentRefunded(paymentRefunded(id));
        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);

        io.micrometer.core.instrument.Counter initiated = registry.get("mq.saga.compensations")
                .tags("service", "order-service", "phase", "initiated",
                        "reason", event.reason())
                .counter();
        io.micrometer.core.instrument.Counter completed = registry.get("mq.saga.compensations")
                .tags("service", "order-service", "phase", "completed",
                        "reason", event.reason())
                .counter();
        assertThat(initiated.count()).as("mq.saga.compensations{phase=initiated}").isEqualTo(1);
        assertThat(completed.count()).as("mq.saga.compensations{phase=completed}").isEqualTo(1);
    }

    @Test
    void handlePaymentRefunded_whenOrderNotCancelling_shouldIgnore() {
        Order order = Order.create("customer-1", amount);
        order.markPaid();
        when(repository.findById(order.getId())).thenReturn(Optional.of(order));

        service.handlePaymentRefunded(paymentRefunded(order.getId()));

        assertThat(order.getStatus()).isEqualTo(OrderStatus.PAID);
        verify(repository, never()).save(any(Order.class));
        verifyNoEventsPublished();
    }

    @Test
    void handlePaymentRefunded_duplicateEventId_shouldHaveNoSideEffects() {
        PaymentRefundedEvent event = paymentRefunded(orderId);
        when(processedSagaEvents.existsByEventId(event.eventId())).thenReturn(true);

        service.handlePaymentRefunded(event);

        verify(repository, never()).findById(any());
        verify(repository, never()).save(any(Order.class));
        verifyNoEventsPublished();
    }

    // ---------- Этап 8B: конкурентность (concurrent duplicate) ----------

    @Test
    void handleInventoryFailed_twoConcurrentDuplicates_exactlyOneCompensation() throws Exception {
        InventoryFailedEvent event = inventoryFailed(orderId);
        Set<UUID> markerStore = ConcurrentHashMap.newKeySet();
        when(processedSagaEvents.existsByEventId(event.eventId()))
                .thenAnswer(inv -> markerStore.contains(event.eventId()));
        when(processedSagaEvents.save(any(ProcessedSagaEvent.class))).thenAnswer(inv -> {
            ProcessedSagaEvent marker = inv.getArgument(0);
            if (!markerStore.add(marker.getEventId())) {
                throw new DataIntegrityViolationException(
                        "duplicate key value violates unique constraint \"pk_processed_saga_events\"");
            }
            return marker;
        });
        // каждый «консьюмер» читает СВОЮ копию DB-ряда (read-modify-write из
        // двух транзакций): обе копии — PAID
        when(repository.findById(orderId)).thenAnswer(inv -> Optional.of(
                Order.readCopy(orderId, "customer-1", amount, OrderStatus.PAID, "corr-saga")));
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        runTwoConsumers(() -> service.handleInventoryFailed(event));

        // ровно одна компенсация: один OrderCancelled, один маркер,
        // некорректного состояния нет (исключения наружу не ушли)
        assertThat(markerStore).containsExactly(event.eventId());
        verify(orderEvents, times(1)).publishOrderCancelled(any());
        verify(orderEvents, never()).publishOrderFailed(any());
    }

    @Test
    void handleInventoryReserved_twoConcurrentDuplicates_orderConfirmedOnce() throws Exception {
        InventoryReservedEvent event = inventoryReserved(orderId);
        Set<UUID> markerStore = ConcurrentHashMap.newKeySet();
        when(processedSagaEvents.existsByEventId(event.eventId()))
                .thenAnswer(inv -> markerStore.contains(event.eventId()));
        when(processedSagaEvents.save(any(ProcessedSagaEvent.class))).thenAnswer(inv -> {
            ProcessedSagaEvent marker = inv.getArgument(0);
            if (!markerStore.add(marker.getEventId())) {
                throw new DataIntegrityViolationException(
                        "duplicate key value violates unique constraint \"pk_processed_saga_events\"");
            }
            return marker;
        });
        when(repository.findById(orderId)).thenAnswer(inv -> Optional.of(
                Order.readCopy(orderId, "customer-1", amount, OrderStatus.PAID, "corr-saga")));
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        runTwoConsumers(() -> service.handleInventoryReserved(event));

        // PAID -> CONFIRMED ровно один раз: победитель сохранил заказ,
        // проигравший остановился на маркере; OrderConfirmed публикует победитель
        verify(repository, times(1)).save(any(Order.class));
        assertThat(markerStore).containsExactly(event.eventId());
        verify(orderEvents, times(1)).publishOrderConfirmed(any());
        verifyNoOtherEventsPublished();
    }

    @Test
    void handlePaymentCompleted_twoConcurrentDuplicates_orderPaidOnce() throws Exception {
        PaymentCompletedEvent event = paymentCompleted(orderId);
        Set<UUID> markerStore = ConcurrentHashMap.newKeySet();
        when(processedPaymentEvents.existsByEventId(event.eventId()))
                .thenAnswer(inv -> markerStore.contains(event.eventId()));
        when(processedPaymentEvents.save(any(ProcessedPaymentEvent.class))).thenAnswer(inv -> {
            ProcessedPaymentEvent marker = inv.getArgument(0);
            if (!markerStore.add(marker.getEventId())) {
                throw new DataIntegrityViolationException(
                        "duplicate key value violates unique constraint \"pk_processed_payment_events\"");
            }
            return marker;
        });
        when(repository.findById(orderId)).thenAnswer(inv -> Optional.of(
                Order.readCopy(orderId, "customer-1", amount, OrderStatus.CREATED, "corr-1")));
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        runTwoConsumers(() -> service.handlePaymentCompleted(event));

        // CREATED -> PAID ровно один раз, ровно один OrderPaid
        verify(repository, times(1)).save(any(Order.class));
        verify(orderEvents, times(1)).publishOrderPaid(any());
        assertThat(markerStore).containsExactly(event.eventId());
    }

    @Test
    void handlePaymentRefunded_twoConcurrentDuplicates_orderCancelledOnce() throws Exception {
        PaymentRefundedEvent event = paymentRefunded(orderId);
        Set<UUID> markerStore = ConcurrentHashMap.newKeySet();
        when(processedSagaEvents.existsByEventId(event.eventId()))
                .thenAnswer(inv -> markerStore.contains(event.eventId()));
        when(processedSagaEvents.save(any(ProcessedSagaEvent.class))).thenAnswer(inv -> {
            ProcessedSagaEvent marker = inv.getArgument(0);
            if (!markerStore.add(marker.getEventId())) {
                throw new DataIntegrityViolationException(
                        "duplicate key value violates unique constraint \"pk_processed_saga_events\"");
            }
            return marker;
        });
        when(repository.findById(orderId)).thenAnswer(inv -> Optional.of(
                Order.readCopy(orderId, "customer-1", amount, OrderStatus.CANCELLING, "corr-saga")));
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        runTwoConsumers(() -> service.handlePaymentRefunded(event));

        // CANCELLING -> CANCELLED ровно один раз, новых событий нет
        verify(repository, times(1)).save(any(Order.class));
        assertThat(markerStore).containsExactly(event.eventId());
        verifyNoEventsPublished();
    }

    @Test
    void handleInventoryFailed_crashBetweenCheckAndMarkerWrite_redeliveryProcessedOnce() {
        InventoryFailedEvent event = inventoryFailed(orderId);
        Set<UUID> markerStore = ConcurrentHashMap.newKeySet();
        AtomicBoolean crashedOnce = new AtomicBoolean(true);
        when(processedSagaEvents.existsByEventId(event.eventId()))
                .thenAnswer(inv -> markerStore.contains(event.eventId()));
        when(processedSagaEvents.save(any(ProcessedSagaEvent.class))).thenAnswer(inv -> {
            ProcessedSagaEvent marker = inv.getArgument(0);
            // первая попытка: «краш» МЕЖДУ проверкой (existsByEventId=false)
            // и записью (save) — транзакция откатится, маркера не останется
            if (crashedOnce.compareAndSet(true, false)) {
                throw new RuntimeException("DB connection lost (crash between check and write)");
            }
            markerStore.add(marker.getEventId());
            return marker;
        });
        when(repository.findById(orderId)).thenAnswer(inv -> Optional.of(
                Order.readCopy(orderId, "customer-1", amount, OrderStatus.PAID, "corr-saga")));
        when(repository.save(any(Order.class))).thenAnswer(inv -> inv.getArgument(0));

        // попытка 1: краш — побочных эффектов нет (компенсация ни потеряна,
        // ни выполнена: маркера в «БД» нет)
        assertThatThrownBy(() -> service.handleInventoryFailed(event))
                .isInstanceOf(RuntimeException.class);
        assertThat(markerStore).as("откат унёс маркер").isEmpty();
        verify(orderEvents, never()).publishOrderCancelled(any());

        // попытка 2 (redelivery): событие обработано как новое — и ровно один раз
        service.handleInventoryFailed(event);
        assertThat(markerStore).containsExactly(event.eventId());
        verify(orderEvents, times(1)).publishOrderCancelled(any());
        verify(repository, times(1)).save(any(Order.class));
    }

    /**
     * Запускает одну и ту же обработку из ДВУХ потоков («два консьюмера»).
     * Любое выбегающее исключение собрано и проваливает тест — «concurrent
     * duplicate не приводит к некорректному состоянию».
     */
    private void runTwoConsumers(ThrowingRunnable action) throws Exception {
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService exec = Executors.newFixedThreadPool(2);
        for (int i = 0; i < 2; i++) {
            exec.submit(() -> {
                try {
                    start.await();
                    action.run();
                } catch (Throwable t) {
                    errors.add(t);
                }
            });
        }
        start.countDown();
        exec.shutdown();
        if (!exec.awaitTermination(30, TimeUnit.SECONDS)) {
            exec.shutdownNow();
            throw new IllegalStateException("consumers did not finish in time");
        }
        assertThat(errors).isEmpty();
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    private void verifyNoEventsPublished() {
        verify(orderEvents, never()).publishOrderCreated(any());
        verify(orderEvents, never()).publishOrderPaid(any());
        verify(orderEvents, never()).publishOrderCancelled(any());
        verify(orderEvents, never()).publishOrderFailed(any());
        verify(orderEvents, never()).publishOrderConfirmed(any());
    }

    private void verifyNoOtherEventsPublished() {
        verify(orderEvents, never()).publishOrderCreated(any());
        verify(orderEvents, never()).publishOrderPaid(any());
        verify(orderEvents, never()).publishOrderCancelled(any());
        verify(orderEvents, never()).publishOrderFailed(any());
    }
}

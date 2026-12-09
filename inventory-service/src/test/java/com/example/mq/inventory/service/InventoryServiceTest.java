package com.example.mq.inventory.service;

import com.example.mq.common.InventoryFailedEvent;
import com.example.mq.common.InventoryReservedEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.common.PaymentCompletedEvent;
import com.example.mq.inventory.domain.InventoryItem;
import com.example.mq.inventory.domain.Reservation;
import com.example.mq.inventory.domain.ReservationStatus;
import com.example.mq.inventory.events.InventoryEventPublisher;
import com.example.mq.inventory.persistence.InventoryItemRepository;
import com.example.mq.inventory.persistence.ProcessedEventRepository;
import com.example.mq.inventory.persistence.ReservationRepository;
import com.example.mq.inventory.simulator.ConsumerFaultSimulator;
import com.example.mq.inventory.simulator.InventorySimulator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.dao.DataIntegrityViolationException;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Unit-тесты InventoryService:
 * <ul>
 *   <li>этап 4: резерв по OrderCreated, ветка «нет на складе»,
 *       идемпотентность дублей;</li>
 *   <li>этап 8 (saga): конкретный резерв (товар + количество), движение
 *       остатков, ветки отказа (нет товара / не хватило остатка),
 *       PaymentCompleted-путь (Kafka), идемпотентность дублей;</li>
 *   <li>этап 8B: конкурентность — маркер eventId (two consumers, ровно один
 *       резерв), бизнес-ключ (orderId, productId), сбой между проверкой
 *       и записью (fault points) не ломает идемпотентность.</li>
 * </ul>
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class InventoryServiceTest {

    @Mock
    private ReservationRepository reservations;

    @Mock
    private InventoryItemRepository items;

    @Mock
    private InventorySimulator simulator;

    @Mock
    private InventoryEventPublisher eventPublisher;

    @Mock
    private ProcessedEventRepository processedEvents;

    private ConsumerFaultSimulator faultSimulator;

    private InventoryService service;
    private UUID orderId;
    private OrderCreatedEvent legacyEvent;

    @BeforeEach
    void setUp() {
        faultSimulator = new ConsumerFaultSimulator();
        service = new InventoryService(reservations, items, simulator, eventPublisher,
                processedEvents, faultSimulator);
        orderId = UUID.randomUUID();
        // наследие этапа 4: событие без товара/количества
        legacyEvent = OrderCreatedEvent.forOrder(orderId, "customer-1",
                new BigDecimal("42.00"), "corr-1");
    }

    // ===================== этап 4: OrderCreated (Rabbit) =====================

    @Test
    void processOrderCreated_whenStockAvailable_shouldReserveAndPublishReserved() {
        when(reservations.existsById(orderId)).thenReturn(false);

        service.processOrderCreated(legacyEvent);

        ArgumentCaptor<Reservation> captor = ArgumentCaptor.forClass(Reservation.class);
        verify(reservations).save(captor.capture());
        Reservation saved = captor.getValue();
        assertThat(saved.getId()).isEqualTo(orderId);
        assertThat(saved.getStatus()).isEqualTo(ReservationStatus.RESERVED);
        assertThat(saved.getCorrelationId()).isEqualTo("corr-1");
        assertThat(saved.getProductId()).isNull();

        ArgumentCaptor<InventoryReservedEvent> reservedCaptor =
                ArgumentCaptor.forClass(InventoryReservedEvent.class);
        verify(eventPublisher).publishInventoryReserved(reservedCaptor.capture());
        assertThat(reservedCaptor.getValue().orderId()).isEqualTo(orderId);
        assertThat(reservedCaptor.getValue().correlationId()).isEqualTo("corr-1");
        verify(eventPublisher, never()).publishInventoryFailed(any());
    }

    @Test
    void processOrderCreated_whenOutOfStock_shouldFailAndPublishFailed() {
        when(reservations.existsById(orderId)).thenReturn(false);
        when(simulator.failureCode(orderId)).thenReturn(com.example.mq.common.InventoryFailureReason.OUT_OF_STOCK);

        service.processOrderCreated(legacyEvent);

        ArgumentCaptor<Reservation> captor = ArgumentCaptor.forClass(Reservation.class);
        verify(reservations).save(captor.capture());
        assertThat(captor.getValue().getStatus()).isEqualTo(ReservationStatus.FAILED);
        assertThat(captor.getValue().getFailureReason()).contains("OUT_OF_STOCK");

        ArgumentCaptor<InventoryFailedEvent> failedCaptor =
                ArgumentCaptor.forClass(InventoryFailedEvent.class);
        verify(eventPublisher).publishInventoryFailed(failedCaptor.capture());
        assertThat(failedCaptor.getValue().orderId()).isEqualTo(orderId);
        verify(eventPublisher, never()).publishInventoryReserved(any());
    }

    @Test
    void processOrderCreated_whenReservationExists_shouldBeIdempotentNoOp() {
        when(reservations.existsById(orderId)).thenReturn(true);
        when(reservations.findById(orderId)).thenReturn(
                Optional.of(Reservation.reserved(orderId, "corr-1")));

        service.processOrderCreated(legacyEvent);

        verify(reservations, never()).save(any(Reservation.class));
        verify(eventPublisher, never()).publishInventoryReserved(any());
        verify(eventPublisher, never()).publishInventoryFailed(any());
    }

    @Test
    void getReservation_whenUnknown_shouldThrowNotFound() {
        when(reservations.findById(any(UUID.class))).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.getReservation(orderId))
                .isInstanceOf(com.example.mq.inventory.api.NotFoundException.class);
    }

    // ===================== этап 8: конкретный резерв (товар + количество) =====================

    @Nested
    @ExtendWith(MockitoExtension.class)
    class Stage8Reservations {

        private UUID paymentId;

        @BeforeEach
        void setUp8() {
            paymentId = UUID.randomUUID();
        }

        private PaymentCompletedEvent paymentCompleted(String product, int qty) {
            return PaymentCompletedEvent.forPayment(paymentId, orderId,
                    new BigDecimal("10.00"), product, qty, "corr-8");
        }

        @Test
        void paymentCompleted_whenStockAvailable_shouldDecrementStockAndPublishReserved() {
            InventoryItem item = InventoryItem.of("product-1", 10);
            when(reservations.existsById(orderId)).thenReturn(false);
            when(simulator.failureCode(orderId)).thenReturn(null);
            when(items.findByProductId("product-1")).thenReturn(Optional.of(item));

            PaymentCompletedEvent event = paymentCompleted("product-1", 3);
            service.processPaymentCompleted(event.eventId(), orderId, "product-1", 3, "corr-8");

            // остаток: 10 -> 7, reserved: 0 -> 3
            assertThat(item.getAvailableQuantity()).isEqualTo(7);
            assertThat(item.getReservedQuantity()).isEqualTo(3);
            verify(items).save(item);

            ArgumentCaptor<Reservation> captor = ArgumentCaptor.forClass(Reservation.class);
            verify(reservations).save(captor.capture());
            Reservation saved = captor.getValue();
            assertThat(saved.getStatus()).isEqualTo(ReservationStatus.RESERVED);
            assertThat(saved.getProductId()).isEqualTo("product-1");
            assertThat(saved.getQuantity()).isEqualTo(3);

            ArgumentCaptor<InventoryReservedEvent> reservedCaptor =
                    ArgumentCaptor.forClass(InventoryReservedEvent.class);
            verify(eventPublisher).publishInventoryReserved(reservedCaptor.capture());
            assertThat(reservedCaptor.getValue().orderId()).isEqualTo(orderId);
            assertThat(reservedCaptor.getValue().productId()).isEqualTo("product-1");
            assertThat(reservedCaptor.getValue().quantity()).isEqualTo(3);
            verify(eventPublisher, never()).publishInventoryFailed(any());
        }

        @Test
        void paymentCompleted_whenNotEnoughStock_shouldFailWithReasonAndPublishFailed() {
            InventoryItem item = InventoryItem.of("product-1", 2);
            when(reservations.existsById(orderId)).thenReturn(false);
            when(simulator.failureCode(orderId)).thenReturn(null);
            when(items.findByProductId("product-1")).thenReturn(Optional.of(item));

            PaymentCompletedEvent event = paymentCompleted("product-1", 5);
            service.processPaymentCompleted(event.eventId(), orderId, "product-1", 5, "corr-8");

            // остаток не тронули
            assertThat(item.getAvailableQuantity()).isEqualTo(2);
            assertThat(item.getReservedQuantity()).isEqualTo(0);
            verify(items, never()).save(any(InventoryItem.class));

            ArgumentCaptor<Reservation> captor = ArgumentCaptor.forClass(Reservation.class);
            verify(reservations).save(captor.capture());
            assertThat(captor.getValue().getStatus()).isEqualTo(ReservationStatus.FAILED);
            assertThat(captor.getValue().getFailureReason())
                    .contains("not enough stock").contains("product-1");

            ArgumentCaptor<InventoryFailedEvent> failedCaptor =
                    ArgumentCaptor.forClass(InventoryFailedEvent.class);
            verify(eventPublisher).publishInventoryFailed(failedCaptor.capture());
            assertThat(failedCaptor.getValue().orderId()).isEqualTo(orderId);
            assertThat(failedCaptor.getValue().reason()).contains("not enough stock");
            verify(eventPublisher, never()).publishInventoryReserved(any());
        }

        @Test
        void paymentCompleted_whenProductUnknown_shouldFailAndPublishFailed() {
            when(reservations.existsById(orderId)).thenReturn(false);
            when(simulator.failureCode(orderId)).thenReturn(null);
            when(items.findByProductId("product-x")).thenReturn(Optional.empty());

            PaymentCompletedEvent event = paymentCompleted("product-x", 1);
            service.processPaymentCompleted(event.eventId(), orderId, "product-x", 1, "corr-8");

            ArgumentCaptor<Reservation> captor = ArgumentCaptor.forClass(Reservation.class);
            verify(reservations).save(captor.capture());
            assertThat(captor.getValue().getStatus()).isEqualTo(ReservationStatus.FAILED);
            assertThat(captor.getValue().getFailureReason()).contains("unknown product");

            verify(eventPublisher).publishInventoryFailed(any(InventoryFailedEvent.class));
            verify(eventPublisher, never()).publishInventoryReserved(any());
        }

        @Test
        void paymentCompleted_whenReservationExists_shouldBeIdempotentNoOp() {
            // дубль PaymentCompleted (redelivery Kafka): запись уже есть — no-op
            when(reservations.existsById(orderId)).thenReturn(true);
            when(reservations.findById(orderId)).thenReturn(Optional.of(
                    Reservation.reserved(orderId, "product-1", 1, "corr-8")));

            PaymentCompletedEvent event = paymentCompleted("product-1", 1);
            service.processPaymentCompleted(event.eventId(), orderId, "product-1", 1, "corr-8");

            verify(reservations, never()).save(any(Reservation.class));
            verifyNoInteractions(items);
            verify(eventPublisher, never()).publishInventoryReserved(any());
            verify(eventPublisher, never()).publishInventoryFailed(any());
        }

        @Test
        void paymentCompleted_simulatorOutOfStock_shouldFailWithSimulatorReason() {
            // детерминированный сценарий «кончилось на складе» (симулятор)
            when(reservations.existsById(orderId)).thenReturn(false);
            when(simulator.failureCode(orderId)).thenReturn(com.example.mq.common.InventoryFailureReason.OUT_OF_STOCK);

            PaymentCompletedEvent event = paymentCompleted("product-1", 1);
            service.processPaymentCompleted(event.eventId(), orderId, "product-1", 1, "corr-8");

            ArgumentCaptor<Reservation> captor = ArgumentCaptor.forClass(Reservation.class);
            verify(reservations).save(captor.capture());
            assertThat(captor.getValue().getStatus()).isEqualTo(ReservationStatus.FAILED);
            assertThat(captor.getValue().getFailureReason()).contains("OUT_OF_STOCK");
            verify(eventPublisher).publishInventoryFailed(any(InventoryFailedEvent.class));
            verify(eventPublisher, never()).publishInventoryReserved(any());
        }

        @Test
        void paymentCompleted_simulatorNewEnumValue_BACKORDER_shouldFailWithThatCode() {
            // этап 12: новое значение enum (BACKORDER) — сервис публикует
            // InventoryFailed c failureCode из словаря (enum в JSON Schema v3),
            // версия события — текущая (v3)
            when(reservations.existsById(orderId)).thenReturn(false);
            when(simulator.failureCode(orderId)).thenReturn(
                    com.example.mq.common.InventoryFailureReason.BACKORDER);

            PaymentCompletedEvent event = paymentCompleted("product-1", 1);
            service.processPaymentCompleted(event.eventId(), orderId, "product-1", 1, "corr-8");

            ArgumentCaptor<Reservation> captor = ArgumentCaptor.forClass(Reservation.class);
            verify(reservations).save(captor.capture());
            assertThat(captor.getValue().getStatus()).isEqualTo(ReservationStatus.FAILED);
            assertThat(captor.getValue().getFailureReason()).contains("BACKORDER");

            ArgumentCaptor<InventoryFailedEvent> failedCaptor =
                    ArgumentCaptor.forClass(InventoryFailedEvent.class);
            verify(eventPublisher).publishInventoryFailed(failedCaptor.capture());
            assertThat(failedCaptor.getValue().failureCode()).isEqualTo("BACKORDER");
            assertThat(failedCaptor.getValue().eventVersion())
                    .isEqualTo(InventoryFailedEvent.CURRENT_VERSION);
            verify(eventPublisher, never()).publishInventoryReserved(any());
        }

        @Test
        void paymentCompleted_withOrderCreatedEvent_shouldUseProductAndQuantity() {
            // OrderCreated с товаром (этап 8-контракт) — тот же путь
            OrderCreatedEvent event = OrderCreatedEvent.forOrder(orderId, "customer-1",
                    new BigDecimal("10.00"), "product-2", 4, "corr-8");
            InventoryItem item = InventoryItem.of("product-2", 100);
            when(reservations.existsById(orderId)).thenReturn(false);
            when(simulator.failureCode(orderId)).thenReturn(null);
            when(items.findByProductId("product-2")).thenReturn(Optional.of(item));

            service.processOrderCreated(event);

            assertThat(item.getAvailableQuantity()).isEqualTo(96);
            assertThat(item.getReservedQuantity()).isEqualTo(4);
            verify(eventPublisher).publishInventoryReserved(any(InventoryReservedEvent.class));
        }

        @Test
        void reservationRelease_reservedToReleased_shouldWork() {
            Reservation r = Reservation.reserved(orderId, "product-1", 2, "corr-8");
            r.release();
            assertThat(r.getStatus()).isEqualTo(ReservationStatus.RELEASED);
            assertThatThrownBy(r::release)
                    .isInstanceOf(IllegalStateException.class);
        }

        @Test
        void itemRelease_reservedBackToAvailable_shouldWork() {
            InventoryItem item = InventoryItem.of("product-1", 8);
            item.reserve(3);
            item.release(3);
            assertThat(item.getAvailableQuantity()).isEqualTo(8);
            assertThat(item.getReservedQuantity()).isEqualTo(0);
        }

        // ---------- Этап 8B: конкурентность (дубли / гонки / сбои) ----------

        /**
         * Mock «БД» с двумя таблицами, моделирующий уникальные ограничения
         * PostgreSQL (putIfAbsent = unique-конфликт = DataIntegrityViolationException):
         * <ul>
         *   <li>{@code processed_events}: eventId -> маркер (PK event_id);</li>
         *   <li>{@code reservations}: orderId -> строка (unique (order_id, product_id)).</li>
         * </ul>
         * Маркер и резерв — в ОДНОЙ транзакции: при конфликте на резерве маркер
         * текущей попытки удаляется из хранилища (откат) — ровно как в PostgreSQL.
         * eventId текущей попытки держится в ThreadLocal (каждый «консьюмер» —
         * свой поток).
         */
        private final class DbMock {
            final Map<UUID, Object> markerStore = new ConcurrentHashMap<>();
            final Map<UUID, Reservation> reservationStore = new ConcurrentHashMap<>();
            final ThreadLocal<UUID> attemptEventId = ThreadLocal.withInitial(() -> null);

            void wire() {
                when(processedEvents.existsByEventId(any(UUID.class)))
                        .thenAnswer(inv -> markerStore.containsKey(inv.getArgument(0)));
                when(processedEvents.save(any())).thenAnswer(inv -> {
                    com.example.mq.inventory.domain.ProcessedEvent m = inv.getArgument(0);
                    if (markerStore.putIfAbsent(m.getEventId(), m) != null) {
                        throw new DataIntegrityViolationException(
                                "duplicate key value violates unique constraint \"pk_processed_events\"");
                    }
                    return m;
                });
                when(reservations.existsById(orderId))
                        .thenAnswer(inv -> reservationStore.containsKey(orderId));
                // последовательно с existsById (в реальной БД — тот же
                // транзакционный снэпшот: existsById=true гарантирует строку)
                when(reservations.findById(orderId))
                        .thenAnswer(inv -> java.util.Optional.ofNullable(reservationStore.get(orderId)));
                when(reservations.save(any(Reservation.class))).thenAnswer(inv -> {
                    Reservation r = inv.getArgument(0);
                    Reservation prev = reservationStore.putIfAbsent(r.getId(), r);
                    if (prev != null && prev != r) {
                        // откат транзакции: маркер этой попытки «пропадает» вместе с ней
                        UUID eid = attemptEventId.get();
                        if (eid != null) {
                            markerStore.remove(eid);
                        }
                        throw new DataIntegrityViolationException(
                                "duplicate key value violates unique constraint \"ux_reservations_order_product\"");
                    }
                    return r;
                });
            }

            /** Зарегистрировать eventId текущей (этого потока) попытки. */
            void beginAttempt(UUID eventId) {
                attemptEventId.set(eventId);
            }
        }

        @Test
        void paymentCompleted_twoConcurrentDuplicates_sameEventId_exactlyOneReservation() throws Exception {
            // «два одинаковых события параллельно»: две поставки ОДНОЙ и той же
            // eventId (redelivery) в двух потоках/инстансах. Гонка разрешается
            // unique(event_id) на маркере: ровно один резерв, ровно одно событие.
            DbMock db = new DbMock();
            db.wire();
            when(simulator.failureCode(orderId)).thenReturn(null);
            // каждый «консьюмер» читает СВОЮ копию строки остатка (read-modify-write)
            when(items.findByProductId("product-1"))
                    .thenAnswer(inv -> Optional.of(InventoryItem.of("product-1", 10)));

            PaymentCompletedEvent event = paymentCompleted("product-1", 2);
            List<Throwable> errors = runTwoConsumers(
                    () -> {
                        db.beginAttempt(event.eventId());
                        service.processPaymentCompleted(event.eventId(), orderId, "product-1", 2, "corr-8b");
                    },
                    () -> {
                        db.beginAttempt(event.eventId());
                        service.processPaymentCompleted(event.eventId(), orderId, "product-1", 2, "corr-8b");
                    });

            // ровно один резерв (RESERVED), ровно один InventoryReserved, ровно
            // один маркер. Проигравший гонку на unique(event_id) — no-op (без save,
            // без события); errors — только ожидаемый DIVE от проигравшего
            // (listener: transient -> redelivery, которая станет no-op).
            assertThat(db.reservationStore).hasSize(1);
            assertThat(db.reservationStore.get(orderId).getStatus())
                    .isEqualTo(ReservationStatus.RESERVED);
            assertThat(db.markerStore).hasSize(1);
            verify(eventPublisher, times(1)).publishInventoryReserved(any());
            verify(eventPublisher, never()).publishInventoryFailed(any());
            errors.forEach(t -> assertThat(t).isInstanceOf(DataIntegrityViolationException.class));
        }

        @Test
        void paymentCompleted_twoConcurrentDifferentEvents_sameBusinessKey_exactlyOneReservation() throws Exception {
            // «дублирующая БИЗНЕС-операция из двух потоков»: разные eventId
            // (два разных события), один и тот же бизнес-ключ orderId+productId.
            // Оба проходят проверку маркера; гонка разрешается либо unique
            // (order_id, product_id) (проигравший откатился), либо «уже есть
            // резерв» (no-op после коммита). Инвариант: один резерв, одно
            // событие (см. assertions).
            DbMock db = new DbMock();
            db.wire();
            when(simulator.failureCode(orderId)).thenReturn(null);
            when(items.findByProductId("product-1"))
                    .thenAnswer(inv -> Optional.of(InventoryItem.of("product-1", 10)));

            PaymentCompletedEvent a = paymentCompleted("product-1", 2);
            PaymentCompletedEvent b = paymentCompleted("product-1", 2);
            List<Throwable> errors = runTwoConsumers(
                    () -> {
                        db.beginAttempt(a.eventId());
                        service.processPaymentCompleted(a.eventId(), orderId, "product-1", 2, "corr-8b");
                    },
                    () -> {
                        db.beginAttempt(b.eventId());
                        service.processPaymentCompleted(b.eventId(), orderId, "product-1", 2, "corr-8b");
                    });

            assertThat(db.reservationStore).hasSize(1);
            assertThat(db.reservationStore.get(orderId).getStatus())
                    .isEqualTo(ReservationStatus.RESERVED);
            // маркер: 1 или 2 — две легитимные последовательности гонки:
            // a) B видит existsById=false до коммита A -> DIVE на unique
            //    (order_id, product_id) -> вся транзакция B (включая маркер)
            //    откатилась — маркер 1;
            // b) B видит existsById=true ПОСЛЕ коммита A -> no-op, и его
            //    маркер eventId=b коммитится вместе с no-op (событие b
            //    действительно обработано: «уже зарезервировано») — маркер 2.
            // Бизнес-инвариант одинаков: ровно ОДИН резерв, ОДНО событие.
            assertThat(db.markerStore.size()).as("маркер: откат no-op (1) или no-op после коммита (2)")
                    .isBetween(1, 2);
            verify(eventPublisher, times(1)).publishInventoryReserved(any());
            verify(eventPublisher, never()).publishInventoryFailed(any());
            errors.forEach(t -> assertThat(t).isInstanceOf(DataIntegrityViolationException.class));
        }

        @Test
        void paymentCompleted_duplicateEventId_shouldBeNoOp() {
            // eventId уже в processed_events (обычная redelivery после commit):
            // ни резерва, ни движения остатка, ни события — чистый no-op.
            UUID eventId = UUID.randomUUID();
            when(processedEvents.existsByEventId(eventId)).thenReturn(true);

            service.processPaymentCompleted(eventId, orderId, "product-1", 1, "corr-8b");

            verifyNoInteractions(reservations);
            verifyNoInteractions(items);
            verify(eventPublisher, never()).publishInventoryReserved(any());
            verify(eventPublisher, never()).publishInventoryFailed(any());
        }

        @Test
        void paymentCompleted_uniqueViolationBetweenCheckAndWrite_redeliveryIsNoOp() {
            // сбой МЕЖДУ проверкой и записью: наше чтение (existsById=false)
            // было до коммита конкурента; unique-ограничение не даёт второго
            // резерва. Транзакция (маркер + резерв) откатывается целиком —
            // redelivery видит закоммиченный резерв победителя и становится
            // чистым no-op: идемпотентность не сломана.
            DbMock db = new DbMock();
            db.wire();
            // конкурентный «победитель» уже записал свою строку резерва
            db.reservationStore.put(orderId,
                    Reservation.reserved(orderId, "product-1", 2, "corr-8b"));
            // ТОЧНОЕ окно гонки (TOCTOU): наше ПЕРВОЕ чтение (existsById=false)
            // было до коммита победителя — проверка и запись видят разные
            // состояния; unique-ограничение ловит это. Redelivery (2-е чтение)
            // уже видит закоммиченную строку.
            when(reservations.existsById(orderId)).thenReturn(false, true);
            when(reservations.findById(orderId))
                    .thenReturn(Optional.of(db.reservationStore.get(orderId)));
            when(simulator.failureCode(orderId)).thenReturn(null);
            when(items.findByProductId("product-1"))
                    .thenAnswer(inv -> Optional.of(InventoryItem.of("product-1", 10)));

            PaymentCompletedEvent event = paymentCompleted("product-1", 2);
            db.beginAttempt(event.eventId());

            // попытка 1: DIVE на unique(order_id, product_id); маркер откатился
            assertThatThrownBy(() -> service.processPaymentCompleted(
                    event.eventId(), orderId, "product-1", 2, "corr-8b"))
                    .isInstanceOf(DataIntegrityViolationException.class);
            assertThat(db.markerStore).isEmpty(); // транзакция откатилась целиком
            verify(eventPublisher, never()).publishInventoryReserved(any());
            verify(eventPublisher, never()).publishInventoryFailed(any());

            // попытка 2 (redelivery): строка победителя закоммичена — чистый no-op
            service.processPaymentCompleted(event.eventId(), orderId, "product-1", 2, "corr-8b");
            verify(reservations, times(1)).save(any(Reservation.class));
            verify(eventPublisher, never()).publishInventoryReserved(any());
        }

        @Test
        void paymentCompleted_faultBeforeMarker_shouldThrowTransientAndOneShotRecovers() {
            // «краш» между получением события и маркером (BEFORE_MARKER):
            // transient -> откат (маркера нет) -> one-shot снимается ->
            // redelivery проходит успешно с первого раза.
            DbMock db = new DbMock();
            db.wire();
            when(simulator.failureCode(orderId)).thenReturn(null);
            when(items.findByProductId("product-1"))
                    .thenAnswer(inv -> Optional.of(InventoryItem.of("product-1", 10)));
            faultSimulator.arm(ConsumerFaultSimulator.FaultPoint.BEFORE_MARKER);

            PaymentCompletedEvent event = paymentCompleted("product-1", 2);
            db.beginAttempt(event.eventId());

            // попытка 1: сбой до маркера — ни маркера, ни резерва, ни события
            assertThatThrownBy(() -> service.processPaymentCompleted(
                    event.eventId(), orderId, "product-1", 2, "corr-8b"))
                    .isInstanceOf(com.example.mq.common.errors.TransientException.class);
            assertThat(db.markerStore).isEmpty();
            assertThat(db.reservationStore).isEmpty();
            verify(eventPublisher, never()).publishInventoryReserved(any());

            // попытка 2 (redelivery): сбой one-shot уже снят — обработка проходит
            service.processPaymentCompleted(event.eventId(), orderId, "product-1", 2, "corr-8b");
            assertThat(db.reservationStore).hasSize(1);
            verify(eventPublisher, times(1)).publishInventoryReserved(any());
        }

        @Test
        void paymentCompleted_faultAfterMarker_shouldThrowTransientWithoutReservation() {
            // «краш» между маркером и бизнес-операцией (AFTER_MARKER):
            // маркер и резерв — в ОДНОЙ транзакции, поэтому откат убирает и
            // маркер, и резерв — redelivery повторяет обработку с нуля.
            DbMock db = new DbMock();
            db.wire();
            when(simulator.failureCode(orderId)).thenReturn(null);
            when(items.findByProductId("product-1"))
                    .thenAnswer(inv -> Optional.of(InventoryItem.of("product-1", 10)));
            faultSimulator.arm(ConsumerFaultSimulator.FaultPoint.AFTER_MARKER);

            PaymentCompletedEvent event = paymentCompleted("product-1", 2);
            db.beginAttempt(event.eventId());

            // попытка 1: сбой после маркера, до резерва
            assertThatThrownBy(() -> service.processPaymentCompleted(
                    event.eventId(), orderId, "product-1", 2, "corr-8b"))
                    .isInstanceOf(com.example.mq.common.errors.TransientException.class);
            assertThat(db.reservationStore).isEmpty();
            verify(eventPublisher, never()).publishInventoryReserved(any());
            // модель отката: маркер, записанный в откатившейся транзакции, «пропадает»
            db.markerStore.clear();

            // попытка 2 (redelivery): с нуля — маркер заново + резерв + событие
            service.processPaymentCompleted(event.eventId(), orderId, "product-1", 2, "corr-8b");
            assertThat(db.markerStore).hasSize(1);
            assertThat(db.reservationStore).hasSize(1);
            verify(eventPublisher, times(1)).publishInventoryReserved(any());
        }

        /**
         * Две обработки из ДВУХ потоков («два консьюмера»). Возвращает
         * выбегающие исключения: для inventory-service DataIntegrityViolationException
         * от проигравшего гонку — ОЖИДАЕМОЕ (listener повторит доставку — no-op
         * после коммита победителя).
         */
        private List<Throwable> runTwoConsumers(ThrowingRunnable a, ThrowingRunnable b)
                throws Exception {
            List<Throwable> errors = new CopyOnWriteArrayList<>();
            CountDownLatch start = new CountDownLatch(1);
            ExecutorService exec = Executors.newFixedThreadPool(2);
            for (ThrowingRunnable task : List.of(a, b)) {
                exec.submit(() -> {
                    try {
                        start.await();
                        task.run();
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
            return errors;
        }

        @FunctionalInterface
        private interface ThrowingRunnable {
            void run() throws Exception;
        }
    }
}

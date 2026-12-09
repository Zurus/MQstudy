package com.example.mq.inventory.service;

import com.example.mq.common.InventoryFailedEvent;
import com.example.mq.common.InventoryReservedEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.inventory.api.NotFoundException;
import com.example.mq.inventory.domain.InventoryItem;
import com.example.mq.inventory.domain.ProcessedEvent;
import com.example.mq.inventory.domain.Reservation;
import com.example.mq.inventory.events.InventoryEventPublisher;
import com.example.mq.inventory.persistence.InventoryItemRepository;
import com.example.mq.inventory.persistence.ProcessedEventRepository;
import com.example.mq.inventory.persistence.ReservationRepository;
import com.example.mq.inventory.simulator.ConsumerFaultSimulator;
import com.example.mq.inventory.simulator.InventorySimulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.interceptor.TransactionAspectSupport;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.UUID;

/**
 * Логика резерва товара (этап 4; этап 8 — saga).
 *
 * <p>Одна OrderCreated/PaymentCompleted — одна запись reservations
 * (id = orderId, бизнес-идемпотентность) + публикация события результата.
 *
 * <p>Этап 8: резерв становится конкретным — товар и количество:
 * <ul>
 *   <li>остаток есть: {@code inventory_items.available -= q},
 *       {@code reserved += q} + reservation RESERVED + InventoryReserved;</li>
 *   <li>остатка нет / товара нет / симулятор «кончилось»:
 *       reservation FAILED + InventoryFailed (saga-компенсация запустится
 *       в order-service);</li>
 *   <li>повтор события (дубль): существующая запись — no-op, событий нет.</li>
 * </ul>
 *
 * <p><b>Этап 8B — идемпотентность в два уровня</b> (см. README «Этап 8B»):
 * <ul>
 *   <li><b>технический (eventId)</b> — маркер {@code processed_events}
 *       (PK event_id) в той же транзакции, что и резерв: redelivery той же
 *       eventId не перерабатывается; конкурентная гонка двух доставок
 *       разрешается unique-ограничением (проигравший — no-op);</li>
 *   <li><b>бизнес (orderId + productId)</b> — unique(order_id, product_id)
 *       на reservations: событие с НОВЫМ eventId на тот же заказ+товар
 *       не создаёт второго резерва (существующая запись — no-op).</li>
 * </ul>
 *
 * <p><b>Публикация события — в той же транзакции, что и запись резерва</b>
 * (порт {@link InventoryEventPublisher}: Rabbit — publisher confirms,
 * Kafka — acks=all + ожидание подтверждения). Почему так:
 * <ul>
 *   <li>сбой публикации (EventPublishException) откатывает и резерв —
 *       «состояние + событие» не расходятся; listener повторит доставку
 *       (bounded retry, затем DLT — без потери и без бесконечного retry);</li>
 *   <li>если брокер подтвердил, а commit не закоммитил (крах) — в топике
 *       есть событие, записи нет: redelivery переработает с нуля и
 *       опубликует событие повторно (новое eventId); consumer'ы
 *       идемпотентны (маркер eventId + guard по статусу) — дубль без
 *       побочных эффектов. Обратный порядок (сначала commit, потом
 *       публикация) дал бы окно «запись есть, события нет» — и saga
 *       застряла бы в PAID навсегда.</li>
 * </ul>
 */
@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);

    private final ReservationRepository reservations;
    private final InventoryItemRepository items;
    private final InventorySimulator simulator;
    private final InventoryEventPublisher eventPublisher;
    private final ProcessedEventRepository processedEvents;
    private final ConsumerFaultSimulator faultSimulator;

    public InventoryService(ReservationRepository reservations,
                            InventoryItemRepository items,
                            InventorySimulator simulator,
                            InventoryEventPublisher eventPublisher,
                            ProcessedEventRepository processedEvents,
                            ConsumerFaultSimulator faultSimulator) {
        this.reservations = reservations;
        this.items = items;
        this.simulator = simulator;
        this.eventPublisher = eventPublisher;
        this.processedEvents = processedEvents;
        this.faultSimulator = faultSimulator;
    }

    /**
     * Этап 4 (Rabbit-путь): OrderCreated -> резерв + событие результата.
     */
    @Transactional
    public void processOrderCreated(OrderCreatedEvent event) {
        processAndPublish(event.eventId(), "ORDER_CREATED", event.orderId(),
                event.productId(),
                event.quantity() == null ? 1 : event.quantity(),
                event.correlationId());
    }

    /**
     * Этап 8 (Kafka-путь, saga): PaymentCompleted -> резерв конкретного
     * товара + событие результата (всё в одной транзакции, см. Javadoc).
     *
     * @param eventId eventId события — техническая дедупликация (этап 8B)
     */
    @Transactional
    public void processPaymentCompleted(UUID eventId, UUID orderId, String productId,
                                        Integer quantity, String correlationId) {
        processAndPublish(eventId, "PAYMENT_COMPLETED", orderId, productId,
                quantity == null ? 1 : quantity, correlationId);
    }

    /**
     * Ядро: маркер eventId + запись резерва (+ движение остатка) и публикация
     * события результата — всё в одной транзакции.
     *
     * <p>Исключения наружу:
     * <ul>
     *   <li>{@code DataAccessException} (БД; вкл. OptimisticLockException
     *       от @Version при параллельной гонке за остаток и unique_violation
     *       на бизнес-ключе reservations) — transient: откат, listener
     *       повторит доставку (повтор станет no-op);</li>
     *   <li>{@code EventPublishException} (брокер не подтвердил
     *       публикацию) — transient: откат, listener повторит доставку.</li>
     * </ul>
     * «Нет на складе» — НЕ исключение: это бизнес-результат
     * (reservation FAILED + InventoryFailed, транзакция коммитится).
     *
     * <p>Идемпотентность (этап 8B, механика этапа 6):
     * <ol>
     *   <li>быстрая проверка: eventId уже в processed_events — no-op;</li>
     *   <li>маркер eventId — в этой же транзакции, ДО бизнес-операции;
     *       flush() обязателен (eventId — назначаемый @Id: без flush INSERT
     *       ушёл бы на коммите и unique-конфликт всплыл бы уже после метода);
     *       в конкурентной гонке unique(event_id) разрешает её: проигравший
     *       ловит DataIntegrityViolationException -> no-op (без второго
     *       резерва и второго события);</li>
     *   <li>бизнес-проверка: резерв по orderId уже есть (бизнес-ключ
     *       orderId+productId, другое eventId) — no-op.</li>
     * </ol>
     */
    private void processAndPublish(UUID eventId, String eventType,
                                   UUID orderId, String productId,
                                   int quantity, String correlationId) {
        // 1) Техническая дедупликация: eventId уже обработан — no-op.
        if (processedEvents.existsByEventId(eventId)) {
            log.info("DUPLICATE event (type={}, eventId={}, orderId={}): already processed "
                            + "— skipping (no second reservation, no re-publish)",
                    eventType, eventId, orderId);
            return;
        }

        // 2) Маркер eventId — в той же транзакции, что и бизнес-операция.
        faultSimulator.trip(ConsumerFaultSimulator.FaultPoint.BEFORE_MARKER);
        try {
            processedEvents.save(ProcessedEvent.of(eventId, eventType, orderId));
            processedEvents.flush();
        } catch (DataIntegrityViolationException e) {
            // конкурентная гонка двух доставок: проигравший — no-op
            markRollbackOnly();
            log.info("DUPLICATE event (type={}, eventId={}, orderId={}): concurrent duplicate "
                            + "lost the race on unique(event_id) — skipping",
                    eventType, eventId, orderId);
            return;
        }
        faultSimulator.trip(ConsumerFaultSimulator.FaultPoint.AFTER_MARKER);

        // 3) Бизнес-идемпотентность: резерв по orderId уже есть
        //    (событие с другим eventId на тот же заказ+товар) — no-op.
        if (reservations.existsById(orderId)) {
            log.info("Order {} already has a reservation (status={}) — duplicate event ignored "
                            + "(eventId={}, correlationId={})",
                    orderId, reservations.findById(orderId).orElseThrow().getStatus(),
                    eventId, correlationId);
            return;
        }

        // Симулятор «склада» (детерминированный сценарий InventoryFailed) —
        // работает и для legacy-событий без товара, как в этапе 4.
        // Этап 12: причина — значение словаря (enum в JSON Schema v3);
        // failureCode — единственный источник правды (outOfStock — legacy-хелпер).
        com.example.mq.common.InventoryFailureReason code = simulator.failureCode(orderId);
        if (code != null) {
            String reason = code.name();
            reservations.save(productId == null
                    ? Reservation.failed(orderId, reason, correlationId)
                    : Reservation.failed(orderId, productId, quantity, reason, correlationId));
            log.info("Order {} reservation FAILED: {} (product={}, qty={}, correlationId={})",
                    orderId, reason, productId, quantity, correlationId);
            eventPublisher.publishInventoryFailed(InventoryFailedEvent.forOrder(
                    orderId, reason, code, correlationId));
            return;
        }

        // Наследие этапов 2-4: событие без товара (старые тесты/демо) —
        // резерв «виртуальный», без движения остатков.
        if (productId == null || productId.isBlank()) {
            reservations.save(Reservation.reserved(orderId, correlationId));
            log.info("Order {} inventory RESERVED (legacy event without product, "
                    + "correlationId={})", orderId, correlationId);
            eventPublisher.publishInventoryReserved(InventoryReservedEvent.forOrder(
                    orderId, correlationId));
            return;
        }

        InventoryItem item = items.findByProductId(productId).orElse(null);
        if (item == null) {
            saveFailed(orderId, productId, quantity,
                    "unknown product: " + productId,
                    com.example.mq.common.InventoryFailureReason.OUT_OF_STOCK, correlationId);
            return;
        }
        if (item.getAvailableQuantity() < quantity) {
            saveFailed(orderId, productId, quantity,
                    "not enough stock for " + productId + " (available="
                            + item.getAvailableQuantity() + ", requested=" + quantity + ")",
                    com.example.mq.common.InventoryFailureReason.OUT_OF_STOCK, correlationId);
            return;
        }

        // Резерв: движение остатка + запись. @Version на item гарантирует,
        // что параллельный резерв того же товара не пройдёт «мимо» остатка.
        item.reserve(quantity);
        items.save(item);
        reservations.save(Reservation.reserved(orderId, productId, quantity, correlationId));
        reservations.flush();
        log.info("Order {} inventory RESERVED: product={}, qty={}, remaining available={} "
                        + "(correlationId={})",
                orderId, productId, quantity, item.getAvailableQuantity(), correlationId);
        eventPublisher.publishInventoryReserved(InventoryReservedEvent.forOrder(
                orderId, productId, quantity, correlationId));
    }

    /** Отказ: FAILED-строка + InventoryFailed (в той же транзакции).
     *  Этап 12: + failureCode (контролируемый словарь, enum в JSON Schema). */
    private void saveFailed(UUID orderId, String productId, int quantity,
                            String reason,
                            com.example.mq.common.InventoryFailureReason failureCode,
                            String correlationId) {
        reservations.save(Reservation.failed(orderId, productId, quantity, reason, correlationId));
        log.info("Order {} reservation FAILED: {} (product={}, qty={}, correlationId={})",
                orderId, reason, productId, quantity, correlationId);
        eventPublisher.publishInventoryFailed(InventoryFailedEvent.forOrder(
                orderId, reason, failureCode, correlationId));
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

    public Reservation getReservation(UUID orderId) {
        return reservations.findById(orderId)
                .orElseThrow(() -> new NotFoundException("Reservation not found: " + orderId));
    }
}

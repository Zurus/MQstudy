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
import com.example.mq.payment.persistence.PaymentRepository;
import com.example.mq.payment.simulator.PaymentSimulator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.UUID;

/**
 * Обработка платежей — базовая state machine (ветка learn, P5).
 *
 * <pre>
 *   (нет) --OrderCreated/REST--> PENDING --шлюз ok--> COMPLETED
 *                                       --шлюз decline--> FAILED
 *   COMPLETED --(задача 20)--> REFUNDED
 * </pre>
 *
 * <p>ЗАГЛУШКА (ветка learn, P5): согласованность вырезана —
 * идемпотентность по eventId (маркеры processed_order_events, задача 15)
 * и saga-компенсация (задача 20) вернутся своими задачами:
 * <ul>
 *   <li>{@link #handleOrderCancelled} — red с наводящим сообщением;</li>
 *   <li>{@link #processOrderCreated} — без маркера: дубль события гасится
 *       только бизнес-проверкой по статусу платежа и unique-ограничением
 *       на payments.order_id (таблица processed_order_events пуста до задачи 15).</li>
 * </ul>
 *
 * <p>Эталон (полная идемпотентность + компенсации, тег reference/v1.0):
 * <pre>
 *   git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/service/PaymentService.java
 * </pre>
 *
 * <p>{@code processOrderCreated} — обработка события OrderCreated
 * <b>без публикации</b>: вызывающий (RabbitMQ- или Kafka-listener) сам
 * публикует PaymentCompleted по возвращённому платёжу.
 */
@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final PaymentRepository repository;
    private final PaymentSimulator simulator;
    private final PaymentMapper mapper;

    public PaymentService(PaymentRepository repository,
                          PaymentSimulator simulator,
                          PaymentMapper mapper) {
        this.repository = repository;
        this.simulator = simulator;
        this.mapper = mapper;
    }

    /**
     * Обработка события OrderCreated (RabbitMQ- или Kafka-listener):
     * создаём/добрабатываем платёж, ходим в «шлюз», возвращаем платёж
     * (или null — повторять нечего). Публикацию PaymentCompleted делает
     * вызывающий listener.
     *
     * <p>Исключения: {@link TransientException} — шлюз временно недоступен
     * (listener: retry с backoff, затем DLT; транзакция откатится —
     * платежа в БД не останется); {@link NonRetryableException} — шлюз
     * отклонил платёж (listener: сразу DLT; FAILED закоммитится —
     * см. noRollbackFor).
     *
     * <p>Без маркера eventId (идемпотентность — задача 15): защита —
     * статус существующего платежа и unique-ограничение на payments.order_id.
     */
    @Transactional(noRollbackFor = NonRetryableException.class)
    public Payment processOrderCreated(OrderCreatedEvent event) {
        Optional<Payment> existing = repository.findByOrderId(event.orderId());
        Payment payment;
        if (existing.isPresent()) {
            payment = existing.get();
            if (payment.getStatus() == PaymentStatus.COMPLETED
                    || payment.getStatus() == PaymentStatus.FAILED) {
                log.info("Payment {} for order {} is already {} — idempotent skip, no re-publish.",
                        payment.getId(), payment.getOrderId(), payment.getStatus());
                return null;
            }
            // PENDING — добираем тот же платёж (не создаём дубль).
            log.info("Payment {} for order {} is PENDING — reprocessing same payment.",
                    payment.getId(), payment.getOrderId());
        } else {
            payment = repository.save(Payment.start(event.orderId(), event.amount()));
            // flush(): INSERT немедленно — unique(order_id) разрешает
            // конкурентную гонку «новый eventId, тот же orderId» до вызова
            // шлюза (а не на коммите, после метода).
            repository.flush();
        }

        Payment result = completeGateway(payment);
        log.info("OrderCreated (eventId={}, orderId={}, correlationId={}) processed: "
                        + "payment {} -> {}.",
                event.eventId(), event.orderId(), event.correlationId(),
                result.getId(), result.getStatus());
        return result;
    }

    /**
     * ЗАГЛУШКА (ветка learn, P5): saga-компенсация вырезана.
     *
     * <p>Сценарий (эталон): order-service получил InventoryFailed, перевёл
     * заказ в CANCELLING и опубликовал OrderCancelled; payment-service
     * возвращает деньги (COMPLETED -> REFUNDED), listener публикует
     * PaymentRefunded.
     */
    @Transactional
    public Payment handleOrderCancelled(OrderCancelledEvent event) {
        throw new UnsupportedOperationException(
                "задача 20: saga-компенсация — OrderCancelled: COMPLETED -> REFUNDED "
                        + "+ PaymentRefunded (маркер eventId против двойного возврата — задача 15)");
    }

    /**
     * Обработка ручного REST-запроса на создание платежа.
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
     * остаётся PENDING, сбой уходит наверх (listener решит: retry/DLT);
     * транзакция целиком откатится — redelivery обработает событие с нуля.
     *
     * <p>{@link NonRetryableException} — шлюз отклонил платёж: платёж
     * FAILED, сбой уходит наверх (listener: DLT); FAILED закоммитится
     * (noRollbackFor на processOrderCreated).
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
            // Отклонение — перманентно: платёж FAILED (закоммитится —
            // noRollbackFor), сбой уходит наверх (listener: DLT).
            payment.fail();
            log.warn("Payment {} for order {}: payment gateway DECLINED the payment ({}).",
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
}

package com.example.mq.inventory.service;

import com.example.mq.common.InventoryFailedEvent;
import com.example.mq.common.InventoryReservedEvent;
import com.example.mq.common.OrderCreatedEvent;
import com.example.mq.inventory.domain.Reservation;
import com.example.mq.inventory.domain.ReservationStatus;
import com.example.mq.inventory.events.InventoryEventPublisher;
import com.example.mq.inventory.persistence.ReservationRepository;
import com.example.mq.inventory.simulator.InventorySimulator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit-тесты InventoryService (этап 4): резерв по OrderCreated,
 * ветка «нет на складе», идемпотентность дублей.
 */
@ExtendWith(MockitoExtension.class)
class InventoryServiceTest {

    @Mock
    private ReservationRepository reservations;

    @Mock
    private InventorySimulator simulator;

    @Mock
    private InventoryEventPublisher eventPublisher;

    private InventoryService service;
    private UUID orderId;
    private OrderCreatedEvent event;

    @BeforeEach
    void setUp() {
        service = new InventoryService(reservations, simulator, eventPublisher);
        orderId = UUID.randomUUID();
        event = OrderCreatedEvent.forOrder(orderId, "customer-1", new BigDecimal("42.00"), "corr-1");
    }

    @Test
    void processOrderCreated_whenStockAvailable_shouldReserveAndPublishReserved() throws Exception {
        when(reservations.existsById(orderId)).thenReturn(false);
        when(simulator.outOfStock(orderId)).thenReturn(false);
        when(reservations.save(any(Reservation.class))).thenAnswer(inv -> inv.getArgument(0));

        service.processOrderCreated(event);

        ArgumentCaptor<Reservation> captor = ArgumentCaptor.forClass(Reservation.class);
        verify(reservations).save(captor.capture());
        Reservation saved = captor.getValue();
        assertThat(saved.getId()).isEqualTo(orderId);
        assertThat(saved.getStatus()).isEqualTo(ReservationStatus.RESERVED);
        assertThat(saved.getCorrelationId()).isEqualTo("corr-1");

        ArgumentCaptor<InventoryReservedEvent> reservedCaptor =
                ArgumentCaptor.forClass(InventoryReservedEvent.class);
        verify(eventPublisher).publishInventoryReserved(reservedCaptor.capture());
        assertThat(reservedCaptor.getValue().orderId()).isEqualTo(orderId);
        assertThat(reservedCaptor.getValue().correlationId()).isEqualTo("corr-1");
        verify(eventPublisher, never()).publishInventoryFailed(any());
    }

    @Test
    void processOrderCreated_whenOutOfStock_shouldFailAndPublishFailed() throws Exception {
        when(reservations.existsById(orderId)).thenReturn(false);
        when(simulator.outOfStock(orderId)).thenReturn(true);
        when(reservations.save(any(Reservation.class))).thenAnswer(inv -> inv.getArgument(0));

        service.processOrderCreated(event);

        ArgumentCaptor<Reservation> captor = ArgumentCaptor.forClass(Reservation.class);
        verify(reservations).save(captor.capture());
        assertThat(captor.getValue().getStatus()).isEqualTo(ReservationStatus.FAILED);
        assertThat(captor.getValue().getFailureReason()).contains("out of stock");

        ArgumentCaptor<InventoryFailedEvent> failedCaptor =
                ArgumentCaptor.forClass(InventoryFailedEvent.class);
        verify(eventPublisher).publishInventoryFailed(failedCaptor.capture());
        assertThat(failedCaptor.getValue().orderId()).isEqualTo(orderId);
        verify(eventPublisher, never()).publishInventoryReserved(any());
    }

    @Test
    void processOrderCreated_whenReservationExists_shouldBeIdempotentNoOp() throws Exception {
        when(reservations.existsById(orderId)).thenReturn(true);

        service.processOrderCreated(event);

        verify(reservations, never()).save(any(Reservation.class));
        verify(eventPublisher, never()).publishInventoryReserved(any());
        verify(eventPublisher, never()).publishInventoryFailed(any());
    }

    @Test
    void getReservation_whenUnknown_shouldThrowNotFound() {
        when(reservations.findById(any(UUID.class))).thenReturn(Optional.empty());

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> service.getReservation(orderId))
                .isInstanceOf(com.example.mq.inventory.api.NotFoundException.class);
    }
}

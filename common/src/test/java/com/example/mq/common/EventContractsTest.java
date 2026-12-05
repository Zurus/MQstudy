package com.example.mq.common;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Тест реестра контрактов событий (этап 8D): диапазон поддерживаемых
 * версий для каждого eventType и классификация входящей версии.
 */
class EventContractsTest {

    @Test
    void registry_containsAllKnownTypes() {
        assertThat(EventContracts.isKnown("OrderCreated")).isTrue();
        assertThat(EventContracts.isKnown("OrderPaid")).isTrue();
        assertThat(EventContracts.isKnown("OrderCancelled")).isTrue();
        assertThat(EventContracts.isKnown("OrderConfirmed")).isTrue(); // новый, 8D
        assertThat(EventContracts.isKnown("OrderFailed")).isTrue();
        assertThat(EventContracts.isKnown("PaymentCompleted")).isTrue();
        assertThat(EventContracts.isKnown("PaymentRefunded")).isTrue();
        assertThat(EventContracts.isKnown("InventoryReserved")).isTrue();
        assertThat(EventContracts.isKnown("InventoryFailed")).isTrue();
        assertThat(EventContracts.isKnown("TotallyNewEvent")).isFalse();
        assertThat(EventContracts.isKnown(null)).isFalse();
    }

    @ParameterizedTest
    @CsvSource({
            "OrderCreated, 1, 3",
            "OrderPaid, 1, 1",
            "OrderCancelled, 1, 1",
            "OrderConfirmed, 1, 1",
            "OrderFailed, 1, 1",
            "PaymentCompleted, 1, 2",
            "PaymentRefunded, 1, 1",
            "InventoryReserved, 1, 2",
            "InventoryFailed, 1, 1"
    })
    void ranges(String type, int oldest, int current) {
        EventContracts.Contract c = EventContracts.contractOf(type);
        assertThat(c).isNotNull();
        assertThat(c.oldestVersion()).isEqualTo(oldest);
        assertThat(c.currentVersion()).isEqualTo(current);
        // текущая версия producer'а всегда в диапазоне consumer'а
        assertThat(EventContracts.versionStatus(type, current))
                .isEqualTo(EventContracts.VersionStatus.SUPPORTED);
        // старейшая поддерживаемая — тоже
        assertThat(EventContracts.versionStatus(type, oldest))
                .isEqualTo(EventContracts.VersionStatus.SUPPORTED);
    }

    @Test
    void versionInRange_isSupported() {
        assertThat(EventContracts.versionStatus("OrderCreated", 2))
                .isEqualTo(EventContracts.VersionStatus.SUPPORTED);
    }

    @Test
    void versionOutOfRange_isUnsupported() {
        // будущее (v99) и несуществующее (v0) — вне [1, 3]
        assertThat(EventContracts.versionStatus("OrderCreated", 99))
                .isEqualTo(EventContracts.VersionStatus.UNSUPPORTED);
        assertThat(EventContracts.versionStatus("OrderCreated", 0))
                .isEqualTo(EventContracts.VersionStatus.UNSUPPORTED);
        assertThat(EventContracts.versionStatus("PaymentCompleted", 3))
                .isEqualTo(EventContracts.VersionStatus.UNSUPPORTED); // [1, 2]
    }

    @Test
    void nullVersion_legacyMessage_isTreatedAsOldest() {
        // запись без eventVersion (5-8C) — считается старейшей:
        // поддерживаемая, consumer её читает
        assertThat(EventContracts.versionStatus("OrderCreated", null))
                .isEqualTo(EventContracts.VersionStatus.SUPPORTED);
    }

    @Test
    void unknownType_isUnknown() {
        assertThat(EventContracts.versionStatus("TotallyNewEvent", 1))
                .isEqualTo(EventContracts.VersionStatus.UNKNOWN_TYPE);
        assertThat(EventContracts.versionStatus(null, 1))
                .isEqualTo(EventContracts.VersionStatus.UNKNOWN_TYPE);
    }

    @Test
    void supportedRange_messageForDlt() {
        assertThat(EventContracts.supportedRange("OrderCreated"))
                .isEqualTo("OrderCreated: supported 1..3");
        assertThat(EventContracts.supportedRange("TotallyNewEvent"))
                .isEqualTo("TotallyNewEvent: unknown event type");
    }
}

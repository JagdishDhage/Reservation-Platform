package com.reservationplatform.inventory.messaging;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.inbox.IdempotentConsumer;
import com.reservationplatform.inventory.InventoryTestcontainers;
import com.reservationplatform.inventory.slot.SlotService;
import com.reservationplatform.inventory.slot.SlotView;

/**
 * {@code make demo-duplicate-delivery}: one ReservationRequested handled 100 times.
 * Not named *Test, so {@code make test} skips it. Fails if the inbox version has a double effect.
 */
@SpringBootTest(properties = {"logging.level.root=WARN", "spring.main.banner-mode=off",
        "outbox.publisher.scheduling-enabled=false"})
@Import(InventoryTestcontainers.class)
class DuplicateDeliveryDemo {

    private static final int DELIVERIES = 100;

    @Autowired
    SlotService slots;

    @Autowired
    ReservationRequestedHandler handler;

    @Autowired
    IdempotentConsumer inbox;

    @Autowired
    EventEnvelopeCodec codec;

    @Autowired
    JdbcClient jdbc;

    @Test
    void printBeforeAndAfter() {
        SlotView naiveSlot = slots.create(5);
        EventEnvelope naiveEvent = requested(naiveSlot.id());
        for (int i = 0; i < DELIVERIES; i++) {
            handler.handleNaively(naiveEvent);
        }

        SlotView fixedSlot = slots.create(5);
        EventEnvelope fixedEvent = requested(fixedSlot.id());
        for (int i = 0; i < DELIVERIES; i++) {
            handler.handle(fixedEvent);
        }

        SlotView crashSlot = slots.create(5);
        EventEnvelope crashEvent = requested(crashSlot.id());
        try {
            inbox.processOnce(crashEvent.eventId(), crashEvent.type(), () -> {
                handler.handleNaively(crashEvent);
                throw new IllegalStateException("simulated crash before commit");
            });
        } catch (IllegalStateException expected) {
            // the consumer "died"; Kafka will redeliver
        }
        for (int i = 0; i < DELIVERIES - 1; i++) {
            handler.handle(crashEvent);
        }

        System.out.printf("%n=== DUPLICATE DELIVERY (failure mode 3): the same ReservationRequested handled %d times ===%n%n",
                DELIVERIES);
        System.out.printf("%-48s %12s %24s%n", "consumer", "seats held", "SlotHeld events emitted");
        row("BEFORE  apply every delivery", naiveSlot, naiveEvent);
        row("AFTER   inbox (processed_message, same txn)", fixedSlot, fixedEvent);
        row("AFTER   crash before commit, then redelivered", crashSlot, crashEvent);
        System.out.println("\nRead it: the seat count is safe even in the naive row, because slot_hold's primary key");
        System.out.println("blocks a second hold. But the naive consumer told reservation-service 'SlotHeld' 100 times.");
        System.out.println("In Phase 3 each of those triggers a payment: 100 charges. The inbox emits exactly one.\n");

        assertThat(answers(fixedEvent)).isEqualTo(1);
        assertThat(answers(crashEvent)).isEqualTo(1);
    }

    private void row(String label, SlotView slot, EventEnvelope event) {
        System.out.printf("%-48s %12d %24d%n", label, slots.get(slot.id()).activeHolds(), answers(event));
    }

    private EventEnvelope requested(UUID slotId) {
        UUID reservationId = UUID.randomUUID();
        return EventEnvelope.newEvent(Events.RESERVATION_REQUESTED, reservationId, 1, null,
                codec.mapper().valueToTree(Map.of("reservationId", reservationId.toString(), "slotId", slotId.toString())));
    }

    private int answers(EventEnvelope event) {
        return jdbc.sql("SELECT count(*) FROM outbox WHERE aggregate_id = :id AND event_type = 'SlotHeld'")
                .param("id", event.aggregateId()).query(Integer.class).single();
    }
}

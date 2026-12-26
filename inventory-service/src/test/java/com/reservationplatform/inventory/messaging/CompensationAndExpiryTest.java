package com.reservationplatform.inventory.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.redpanda.RedpandaContainer;

import com.reservationplatform.common.event.EventEnvelope;
import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.inbox.IdempotentConsumer;
import com.reservationplatform.common.outbox.OutboxWriter;
import com.reservationplatform.inventory.InventoryTestcontainers;
import com.reservationplatform.inventory.TopicReader;
import com.reservationplatform.inventory.expiry.HoldExpirer;
import com.reservationplatform.inventory.hold.ConditionalUpdateHoldStrategy;
import com.reservationplatform.inventory.hold.HoldResult;
import com.reservationplatform.inventory.slot.SlotRepository;
import com.reservationplatform.inventory.slot.SlotService;
import com.reservationplatform.inventory.slot.SlotView;

/** Giving seats back: compensation (ReleaseSlot), confirmation, and the hold-expiry safety net. */
@SpringBootTest
@Import(InventoryTestcontainers.class)
class CompensationAndExpiryTest {

    @Autowired
    SlotService slots;

    @Autowired
    SlotRepository slotRepository;

    @Autowired
    ConditionalUpdateHoldStrategy hold;

    @Autowired
    ReleaseSlotHandler releaseHandler;

    @Autowired
    ReservationConfirmedHandler confirmHandler;

    @Autowired
    HoldExpirer expirer;

    @Autowired
    IdempotentConsumer inbox;

    @Autowired
    OutboxWriter outbox;

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    EventEnvelopeCodec codec;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    RedpandaContainer redpanda;

    @Test
    void releaseSlotThroughKafkaGivesTheSeatBackAndAnswersSlotReleased() {
        SlotView slot = slots.create(1);
        UUID reservationId = heldReservation(slot);

        kafka.send(Topics.RESERVATION_EVENTS, reservationId.toString(), codec.toJson(releaseSlot(reservationId, slot)))
                .join();

        List<EventEnvelope> answers = answersFor(reservationId, 1, Duration.ofSeconds(20));
        assertThat(answers).hasSize(1);
        assertThat(answers.getFirst().payload().get("reason").asString()).isEqualTo(Events.REASON_COMPENSATION);
        assertThat(answers.getFirst().payload().get("released").asBoolean()).isTrue();
        assertThat(slots.get(slot.id())).extracting(SlotView::available, SlotView::activeHolds).containsExactly(1, 0);
        assertThat(holdStatus(reservationId)).isEqualTo("RELEASED");
    }

    @Test
    void aRetriedReleaseWithANewEventIdGivesTheSeatBackOnlyOnceButStillAnswers() {
        SlotView slot = slots.create(1);
        UUID reservationId = heldReservation(slot);

        releaseHandler.handle(releaseSlot(reservationId, slot));
        releaseHandler.handle(releaseSlot(reservationId, slot)); // the orchestrator's retry

        assertThat(slots.get(slot.id()).available()).as("not 2: capacity is 1").isEqualTo(1);
        assertThat(outboxAnswers(reservationId)).containsExactly("true", "false");
    }

    @Test
    void aFailingReleaseChangesNothingAndLeavesTheEventUnprocessedForRetry() {
        SlotView slot = slots.create(1);
        UUID reservationId = heldReservation(slot);
        ReleaseSlotHandler alwaysFails = new ReleaseSlotHandler(inbox, slotRepository, outbox, codec, 1.0);
        EventEnvelope command = releaseSlot(reservationId, slot);

        assertThatThrownBy(() -> alwaysFails.handle(command)).isInstanceOf(SimulatedReleaseFailure.class);

        assertThat(holdStatus(reservationId)).isEqualTo("HELD");
        assertThat(slots.get(slot.id()).available()).isZero();
        assertThat(isProcessed(command.eventId())).as("marker rolled back with the effect").isFalse();
        assertThat(releaseHandler.handle(command)).as("the redelivery is applied").isTrue();
        assertThat(slots.get(slot.id()).available()).isEqualTo(1);
    }

    @Test
    void anExpiredUnpaidHoldIsReleasedAndAnnouncedAsExpired() {
        SlotView slot = slots.create(1);
        UUID reservationId = heldReservation(slot);
        expireNow(reservationId);

        releaseAllDue();

        assertThat(holdStatus(reservationId)).isEqualTo("RELEASED");
        assertThat(slots.get(slot.id())).extracting(SlotView::available, SlotView::activeHolds).containsExactly(1, 0);
        List<EventEnvelope> answers = answersFor(reservationId, 1, Duration.ofSeconds(20));
        assertThat(answers.getFirst().payload().get("reason").asString()).isEqualTo(Events.REASON_EXPIRED);
    }

    @Test
    void aConfirmedHoldIsNeverReleasedByExpiry() {
        SlotView slot = slots.create(1);
        UUID reservationId = heldReservation(slot);
        confirmHandler.handle(event(Events.RESERVATION_CONFIRMED, reservationId,
                new Events.ReservationConfirmed(reservationId, slot.id())));
        expireNow(reservationId);

        releaseAllDue();

        assertThat(holdStatus(reservationId)).isEqualTo("CONFIRMED");
        assertThat(slots.get(slot.id())).extracting(SlotView::available, SlotView::activeHolds).containsExactly(0, 1);
    }

    @Test
    void releaseAfterExpiryDoesNotGiveTheSeatBackTwice() {
        SlotView slot = slots.create(1);
        UUID reservationId = heldReservation(slot);
        expireNow(reservationId);
        releaseAllDue();

        releaseHandler.handle(releaseSlot(reservationId, slot));

        assertThat(slots.get(slot.id()).available()).isEqualTo(1);
    }

    private UUID heldReservation(SlotView slot) {
        UUID reservationId = UUID.randomUUID();
        assertThat(hold.hold(slot.id(), reservationId)).isEqualTo(HoldResult.HELD);
        return reservationId;
    }

    /** Releases every due hold, however many other tests left behind. */
    private void releaseAllDue() {
        while (expirer.releaseExpiredBatch() > 0) {
            // keep going until a batch finds nothing
        }
    }

    private void expireNow(UUID reservationId) {
        jdbc.sql("UPDATE slot_hold SET expires_at = now() - interval '1 minute' WHERE reservation_id = :id")
                .param("id", reservationId).update();
    }

    private EventEnvelope releaseSlot(UUID reservationId, SlotView slot) {
        return event(Events.RELEASE_SLOT, reservationId, new Events.ReleaseSlot(reservationId, slot.id()));
    }

    private EventEnvelope event(String type, UUID reservationId, Object payload) {
        return EventEnvelope.newEvent(type, reservationId, 1, null, codec.mapper().valueToTree(payload));
    }

    private String holdStatus(UUID reservationId) {
        return jdbc.sql("SELECT status FROM slot_hold WHERE reservation_id = :id")
                .param("id", reservationId).query(String.class).single();
    }

    /** The "released" flag of each SlotReleased this reservation got, in write order. */
    private List<String> outboxAnswers(UUID reservationId) {
        return jdbc.sql("""
                        SELECT envelope -> 'payload' ->> 'released' FROM outbox
                        WHERE aggregate_id = :id AND event_type = 'SlotReleased' ORDER BY seq
                        """)
                .param("id", reservationId).query(String.class).list();
    }

    private boolean isProcessed(UUID eventId) {
        return jdbc.sql("SELECT EXISTS (SELECT 1 FROM processed_message WHERE event_id = :id)")
                .param("id", eventId).query(Boolean.class).single();
    }

    private List<EventEnvelope> answersFor(UUID reservationId, int expected, Duration maxWait) {
        return TopicReader.read(redpanda.getBootstrapServers(), Topics.INVENTORY_EVENTS,
                e -> reservationId.equals(e.aggregateId()) && Events.SLOT_RELEASED.equals(e.type()), expected, maxWait);
    }
}

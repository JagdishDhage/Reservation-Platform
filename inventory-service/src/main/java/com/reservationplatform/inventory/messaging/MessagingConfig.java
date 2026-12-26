package com.reservationplatform.inventory.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.support.TransactionTemplate;

import com.reservationplatform.common.event.EventEnvelopeCodec;
import com.reservationplatform.common.inbox.IdempotentConsumer;
import com.reservationplatform.common.outbox.OutboxWriter;
import com.reservationplatform.inventory.hold.ConditionalUpdateHoldStrategy;
import com.reservationplatform.inventory.slot.SlotRepository;

import io.micrometer.core.instrument.MeterRegistry;

@Configuration
public class MessagingConfig {

    private static final Logger log = LoggerFactory.getLogger(MessagingConfig.class);

    @Bean
    ReservationRequestedHandler reservationRequestedHandler(ConditionalUpdateHoldStrategy hold, OutboxWriter outbox,
                                                            IdempotentConsumer inbox, TransactionTemplate tx,
                                                            EventEnvelopeCodec codec) {
        return new ReservationRequestedHandler(hold, outbox, inbox, tx, codec);
    }

    @Bean
    ReleaseSlotHandler releaseSlotHandler(IdempotentConsumer inbox, SlotRepository slots, OutboxWriter outbox,
                                          EventEnvelopeCodec codec,
                                          @Value("${inventory.chaos.release-fail-rate:0}") double failRate) {
        if (failRate > 0) {
            log.warn("CHAOS: {}% of slot releases will fail (inventory.chaos.release-fail-rate)", failRate * 100);
        }
        return new ReleaseSlotHandler(inbox, slots, outbox, codec, failRate);
    }

    @Bean
    ReservationConfirmedHandler reservationConfirmedHandler(IdempotentConsumer inbox, SlotRepository slots,
                                                            EventEnvelopeCodec codec, MeterRegistry meters) {
        return new ReservationConfirmedHandler(inbox, slots, codec, meters);
    }

    @Bean
    ReservationEventsListener reservationEventsListener(
            EventEnvelopeCodec codec, ReservationRequestedHandler holdHandler, ReleaseSlotHandler releaseHandler,
            ReservationConfirmedHandler confirmHandler,
            @Value("${demo.naive.duplicate-delivery:false}") boolean naive) {
        if (naive) {
            log.warn("DEMO MODE: naive consumer is active. Redelivered events WILL be applied again.");
        }
        return new ReservationEventsListener(codec, holdHandler, releaseHandler, confirmHandler, naive);
    }
}

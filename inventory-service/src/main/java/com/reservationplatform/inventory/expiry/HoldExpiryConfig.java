package com.reservationplatform.inventory.expiry;

import java.time.Clock;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionTemplate;

import com.reservationplatform.common.outbox.OutboxWriter;
import com.reservationplatform.inventory.slot.SlotRepository;

@Configuration
public class HoldExpiryConfig {

    @Bean
    HoldExpirer holdExpirer(JdbcClient jdbc, TransactionTemplate tx, SlotRepository slots, OutboxWriter outbox,
                            Clock clock, @Value("${inventory.hold.expiry.batch-size:100}") int batchSize) {
        return new HoldExpirer(jdbc, tx, slots, outbox, clock, batchSize);
    }

    /** Separate bean so tests can switch the timer off and call the expirer directly. */
    @Bean
    @ConditionalOnProperty(name = "inventory.hold.expiry.scheduling-enabled", havingValue = "true", matchIfMissing = true)
    HoldExpiryScheduler holdExpiryScheduler(HoldExpirer expirer) {
        return new HoldExpiryScheduler(expirer);
    }

    public static class HoldExpiryScheduler {

        private static final Logger log = LoggerFactory.getLogger(HoldExpiryScheduler.class);

        private final HoldExpirer expirer;

        HoldExpiryScheduler(HoldExpirer expirer) {
            this.expirer = expirer;
        }

        @Scheduled(fixedDelayString = "${inventory.hold.expiry.interval:5s}")
        public void run() {
            try {
                int released = expirer.releaseExpiredBatch();
                if (released > 0) {
                    log.info("Hold expiry released {} unpaid seat(s)", released);
                }
            } catch (RuntimeException e) {
                // Never let one failed run stop the timer; the next run retries the same holds.
                log.error("Hold expiry run failed", e);
            }
        }
    }
}

package com.reservationplatform.inventory.guard;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.event.EventListener;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.event.TransactionalEventListener;

import com.reservationplatform.inventory.hold.ConditionalUpdateHoldStrategy;
import com.reservationplatform.inventory.slot.SlotSeatsChanged;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

@Configuration
public class CapacityGuardConfig {

    @Bean
    CapacityGuard capacityGuard(StringRedisTemplate redis, JdbcClient jdbc) {
        return new CapacityGuard(redis, jdbc);
    }

    @Bean
    GuardedHoldStrategy guardedHoldStrategy(CapacityGuard guard, ConditionalUpdateHoldStrategy decider,
                                            JdbcClient jdbc, MeterRegistry meters) {
        Counter rejectedEarly = Counter.builder("inventory.guard.rejected")
                .description("Holds turned away by the Redis capacity guard before reaching Postgres")
                .register(meters);
        return new GuardedHoldStrategy(guard, decider, jdbc, rejectedEarly);
    }

    /** Keeps the counter in step with committed seat changes (never with rolled-back ones). */
    @Bean
    GuardAdjuster guardAdjuster(CapacityGuard guard) {
        return new GuardAdjuster(guard);
    }

    /** Separate bean so tests can switch the timer off and reconcile by hand. */
    @Bean
    @ConditionalOnProperty(name = "inventory.capacity-guard.reconcile.scheduling-enabled", havingValue = "true",
            matchIfMissing = true)
    GuardReconciler guardReconciler(CapacityGuard guard) {
        return new GuardReconciler(guard);
    }

    public static class GuardAdjuster {

        private final CapacityGuard guard;

        GuardAdjuster(CapacityGuard guard) {
            this.guard = guard;
        }

        @TransactionalEventListener(fallbackExecution = true)
        public void onSeatsChanged(SlotSeatsChanged change) {
            guard.adjust(change.slotId(), change.delta());
        }
    }

    /** At startup and then periodically, Postgres overwrites every counter: drift cannot last. */
    public static class GuardReconciler {

        private static final Logger log = LoggerFactory.getLogger(GuardReconciler.class);

        private final CapacityGuard guard;

        GuardReconciler(CapacityGuard guard) {
            this.guard = guard;
        }

        @EventListener(ApplicationReadyEvent.class)
        public void atStartup() {
            log.info("Capacity guard reconciled {} slot counter(s) from Postgres", guard.reconcileFromPostgres());
        }

        @Scheduled(fixedDelayString = "${inventory.capacity-guard.reconcile.interval:10s}",
                initialDelayString = "${inventory.capacity-guard.reconcile.interval:10s}")
        public void periodically() {
            try {
                guard.reconcileFromPostgres();
            } catch (RuntimeException e) {
                log.error("Capacity guard reconcile failed", e);
            }
        }
    }
}

package com.reservationplatform.inventory.hold;

import java.time.Clock;
import java.time.Duration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import com.reservationplatform.inventory.guard.GuardedHoldStrategy;

/**
 * Builds all three hold strategies and picks the one the HTTP API uses.
 *
 * <p>All three always exist as beans so tests and the demo can run them side by side in one
 * application. The fixed one is used behind the Redis capacity guard (Phase 4, {@link GuardedHoldStrategy}). The {@code @Primary} bean is the one injected wherever a plain
 * {@link HoldStrategy} is asked for (the controller).
 */
@Configuration
public class HoldStrategyConfig {

    private static final Logger log = LoggerFactory.getLogger(HoldStrategyConfig.class);

    /**
     * The fix runs in a NESTED transaction (a savepoint when a transaction is already open).
     * Called from the HTTP API there is no outer transaction, so NESTED simply starts one.
     * Called from the Kafka consumer, it runs inside the inbox transaction; a sold-out rollback
     * then undoes only the hold attempt (back to the savepoint), while the processed_message row
     * and the SlotRejected outbox event still commit. With plain REQUIRED, setRollbackOnly()
     * would doom the whole consumer transaction.
     */
    @Bean
    ConditionalUpdateHoldStrategy conditionalUpdateHoldStrategy(
            JdbcClient jdbc, PlatformTransactionManager txManager, Clock clock,
            @Value("${inventory.hold.ttl:10m}") Duration holdTtl, ApplicationEventPublisher events) {
        TransactionTemplate nested = new TransactionTemplate(txManager);
        nested.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
        return new ConditionalUpdateHoldStrategy(jdbc, nested, clock, holdTtl, events);
    }

    @Bean
    NaiveReadThenWriteHoldStrategy naiveReadThenWriteHoldStrategy(
            JdbcClient jdbc, TransactionTemplate tx, Clock clock,
            @Value("${inventory.hold.ttl:10m}") Duration holdTtl, ApplicationEventPublisher events) {
        return new NaiveReadThenWriteHoldStrategy(jdbc, tx, clock, holdTtl, events);
    }

    @Bean
    RedisLockHoldStrategy redisLockHoldStrategy(
            StringRedisTemplate redis, NaiveReadThenWriteHoldStrategy naive,
            @Value("${demo.experiment.redis-lock-ttl:2s}") Duration lockTtl,
            @Value("${demo.experiment.redis-lock-acquire-timeout:10s}") Duration acquireTimeout) {
        return new RedisLockHoldStrategy(redis, naive, lockTtl, acquireTimeout, () -> { });
    }

    @Bean
    @Primary
    HoldStrategy activeHoldStrategy(
            @Value("${demo.naive.last-slot-race:false}") boolean naiveEnabled,
            @Value("${demo.experiment.redis-lock:false}") boolean redisLockEnabled,
            GuardedHoldStrategy fixed,
            NaiveReadThenWriteHoldStrategy naive,
            RedisLockHoldStrategy redisLock) {
        if (naiveEnabled && redisLockEnabled) {
            throw new IllegalStateException(
                    "Set at most one of demo.naive.last-slot-race and demo.experiment.redis-lock");
        }
        if (naiveEnabled) {
            log.warn("DEMO MODE: naive read-then-write hold is active. This service WILL oversell slots.");
            return naive;
        }
        if (redisLockEnabled) {
            log.warn("DEMO MODE: Redis-lock hold experiment is active. Slots can be oversold if a holder pauses.");
            return redisLock;
        }
        return fixed;
    }

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }
}

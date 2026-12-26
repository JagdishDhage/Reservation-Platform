package com.reservationplatform.inventory.hold;

import java.time.Clock;
import java.time.Duration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Builds all three hold strategies and picks the one the HTTP API uses.
 *
 * <p>All three always exist as beans so tests and the demo can run them side by side in one
 * application. The {@code @Primary} bean is the one injected wherever a plain
 * {@link HoldStrategy} is asked for (the controller).
 */
@Configuration
public class HoldStrategyConfig {

    private static final Logger log = LoggerFactory.getLogger(HoldStrategyConfig.class);

    @Bean
    ConditionalUpdateHoldStrategy conditionalUpdateHoldStrategy(
            JdbcClient jdbc, TransactionTemplate tx, Clock clock,
            @Value("${inventory.hold.ttl:10m}") Duration holdTtl) {
        return new ConditionalUpdateHoldStrategy(jdbc, tx, clock, holdTtl);
    }

    @Bean
    NaiveReadThenWriteHoldStrategy naiveReadThenWriteHoldStrategy(
            JdbcClient jdbc, TransactionTemplate tx, Clock clock,
            @Value("${inventory.hold.ttl:10m}") Duration holdTtl) {
        return new NaiveReadThenWriteHoldStrategy(jdbc, tx, clock, holdTtl);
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
            ConditionalUpdateHoldStrategy fixed,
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

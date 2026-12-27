package com.reservationplatform.inventory.cache;

import java.time.Duration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.transaction.event.TransactionalEventListener;

import com.reservationplatform.inventory.slot.SlotRepository;
import com.reservationplatform.inventory.slot.SlotSeatsChanged;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/** Builds both slot caches (the demo compares them) and picks the active one by flag. */
@Configuration
public class SlotCacheConfig {

    private static final Logger log = LoggerFactory.getLogger(SlotCacheConfig.class);

    @Bean
    SlotViewStore slotViewStore(StringRedisTemplate redis, MeterRegistry meters) {
        return new SlotViewStore(redis, meters);
    }

    /** Every Postgres read made to answer GET /slots/{id}. The stampede demo counts this. */
    @Bean
    Counter slotViewDbLoads(MeterRegistry meters) {
        return Counter.builder("slot.view.db.loads")
                .description("Postgres reads made to answer GET /slots/{id} (cache misses)")
                .register(meters);
    }

    @Bean
    NaiveSlotViewCache naiveSlotViewCache(SlotViewStore store, SlotRepository slots, Counter slotViewDbLoads) {
        return new NaiveSlotViewCache(store, slots, slotViewDbLoads);
    }

    @Bean
    StampedeProtectedSlotViewCache stampedeProtectedSlotViewCache(
            SlotViewStore store, StringRedisTemplate redis, SlotRepository slots, Counter slotViewDbLoads,
            @Value("${inventory.cache.max-wait-for-rebuild:500ms}") Duration maxWait) {
        return new StampedeProtectedSlotViewCache(store, redis, slots, slotViewDbLoads, maxWait);
    }

    @Bean
    @Primary
    SlotViewCache activeSlotViewCache(@Value("${demo.naive.cache-stampede:false}") boolean naive,
                                      NaiveSlotViewCache naiveCache, StampedeProtectedSlotViewCache fixed) {
        if (naive) {
            log.warn("DEMO MODE: naive slot cache is active. An expiring hot key WILL stampede Postgres.");
            return naiveCache;
        }
        return fixed;
    }

    /**
     * Drops the cached copy once a seat change has COMMITTED. Evicting before the commit would let
     * a reader re-cache the old value in between. (A reader that loaded the old value just before
     * the commit can still write it back afterwards; the TTL bounds how long that stale copy lives.)
     * {@code fallbackExecution}: a change made outside a transaction is evicted at once.
     */
    @Bean
    SlotCacheEvictor slotCacheEvictor(SlotViewCache cache) {
        return new SlotCacheEvictor(cache);
    }

    public static class SlotCacheEvictor {

        private final SlotViewCache cache;

        SlotCacheEvictor(SlotViewCache cache) {
            this.cache = cache;
        }

        @TransactionalEventListener(fallbackExecution = true)
        public void onSeatsChanged(SlotSeatsChanged change) {
            cache.evict(change.slotId());
        }
    }
}

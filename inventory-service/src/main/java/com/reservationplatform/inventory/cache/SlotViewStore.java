package com.reservationplatform.inventory.cache;

import java.time.Duration;
import java.util.UUID;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;

import com.reservationplatform.inventory.slot.SlotView;

import tools.jackson.databind.json.JsonMapper;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * The Redis side of the slot cache: keys, JSON, and "Redis is down" handling in ONE place.
 * Every Redis error is caught and logged, and the caller treats it as "no cache": a Redis outage
 * makes {@code GET /slots/{id}} slower, never wrong.
 */
class SlotViewStore {

    private static final Logger log = LoggerFactory.getLogger(SlotViewStore.class);
    /** Negative cache marker: "Postgres said this slot does not exist". */
    static final String MISSING = "__missing__";

    private final StringRedisTemplate redis;
    private final JsonMapper json = JsonMapper.builder().build();
    private final Counter hits;
    private final Counter misses;
    private final Counter unavailable;

    /**
     * Phase 6: {@code slot.view.cache.lookups{result}} counts each request's first look into Redis
     * (hit, miss, or Redis unavailable). Hit ratio = hit / all. Waiting readers re-checking during
     * a rebuild use {@link #peek} and are not counted, so a stampede does not inflate the misses.
     */
    SlotViewStore(StringRedisTemplate redis, MeterRegistry meters) {
        this.redis = redis;
        this.hits = lookups(meters, "hit");
        this.misses = lookups(meters, "miss");
        this.unavailable = lookups(meters, "unavailable");
    }

    private static Counter lookups(MeterRegistry meters, String result) {
        return Counter.builder("slot.view.cache.lookups")
                .description("First cache lookup per GET /slots/{id}, by result")
                .tag("result", result)
                .register(meters);
    }

    static String key(UUID slotId) {
        return "slot:view:" + slotId;
    }

    /** The cached value (JSON or MISSING), null on a miss, or {@link Lookup#UNAVAILABLE} if Redis failed. */
    Lookup read(UUID slotId) {
        Lookup lookup = peek(slotId);
        (lookup.hit() ? hits : lookup.available() ? misses : unavailable).increment();
        return lookup;
    }

    /** Like {@link #read}, but not counted in the hit ratio (for re-checks while waiting). */
    Lookup peek(UUID slotId) {
        try {
            String value = redis.opsForValue().get(key(slotId));
            return value == null ? Lookup.MISS : new Lookup(value, true);
        } catch (DataAccessException e) {
            log.warn("Redis unavailable, reading slot {} from Postgres: {}", slotId, e.getMessage());
            return Lookup.UNAVAILABLE;
        }
    }

    void write(UUID slotId, SlotView view, Duration ttl) {
        quietly(() -> redis.opsForValue().set(key(slotId), json.writeValueAsString(view), ttl));
    }

    void writeMissing(UUID slotId, Duration ttl) {
        quietly(() -> redis.opsForValue().set(key(slotId), MISSING, ttl));
    }

    void delete(UUID slotId) {
        quietly(() -> redis.delete(key(slotId)));
    }

    SlotView parse(String value) {
        return json.readValue(value, SlotView.class);
    }

    /** Runs a Redis call that may fail; returns null instead of throwing. */
    <T> T orNull(Supplier<T> call) {
        try {
            return call.get();
        } catch (DataAccessException e) {
            log.warn("Redis call failed, continuing without the cache: {}", e.getMessage());
            return null;
        }
    }

    private void quietly(Runnable call) {
        orNull(() -> {
            call.run();
            return null;
        });
    }

    /**
     * @param value     the raw cached string (JSON or MISSING); null on a miss
     * @param available false when Redis could not be asked at all
     */
    record Lookup(String value, boolean available) {
        static final Lookup MISS = new Lookup(null, true);
        static final Lookup UNAVAILABLE = new Lookup(null, false);

        boolean hit() {
            return value != null;
        }
    }
}

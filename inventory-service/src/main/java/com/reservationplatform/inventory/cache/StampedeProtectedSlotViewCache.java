package com.reservationplatform.inventory.cache;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

import org.springframework.data.redis.core.StringRedisTemplate;

import com.reservationplatform.inventory.slot.SlotRepository;
import com.reservationplatform.inventory.slot.SlotView;

import io.micrometer.core.instrument.Counter;

/**
 * THE FIX for failure mode 6 (cache stampede). Three protections:
 * <ol>
 *   <li><b>Single-flight rebuild.</b> On a miss, a request must win
 *       {@code SET slot:view:lock:<id> <token> NX PX 2000} before it may query Postgres. Only the
 *       winner queries; everyone else polls the cache every 10 ms for up to 500 ms and gets the
 *       value the winner stored. If the winner is too slow (or died), a waiter queries Postgres
 *       itself: waiting is bounded, so a stuck rebuild can never hang reads.</li>
 *   <li><b>TTL jitter.</b> 30 s plus or minus 20%, so keys written at the same moment do not all
 *       expire at the same moment.</li>
 *   <li><b>Negative cache.</b> "No such slot" is cached for 5 s, so a flood of requests for a wrong
 *       id does not reach Postgres.</li>
 * </ol>
 * The lock lives in Redis, not in Java, so it also works across several inventory instances.
 * It only decides who refills a cache; it protects nothing that must be correct (compare the
 * Redis lock in Phase 1, which was asked to protect capacity and could not).
 */
public class StampedeProtectedSlotViewCache implements SlotViewCache {

    private static final Duration BASE_TTL = Duration.ofSeconds(30);
    private static final double JITTER = 0.2;
    private static final Duration MISSING_TTL = Duration.ofSeconds(5);
    private static final Duration LOCK_TTL = Duration.ofSeconds(2);
    private static final Duration POLL_INTERVAL = Duration.ofMillis(10);

    private final SlotViewStore store;
    private final StringRedisTemplate redis;
    private final SlotRepository slots;
    private final Counter dbLoads;
    private final Duration maxWait;

    StampedeProtectedSlotViewCache(SlotViewStore store, StringRedisTemplate redis, SlotRepository slots,
                                   Counter dbLoads, Duration maxWait) {
        this.store = store;
        this.redis = redis;
        this.slots = slots;
        this.dbLoads = dbLoads;
        this.maxWait = maxWait;
    }

    @Override
    public Optional<SlotView> get(UUID slotId) {
        SlotViewStore.Lookup cached = store.read(slotId);
        if (cached.hit()) {
            return decode(cached.value());
        }
        if (!cached.available()) {
            return loadFromPostgres(slotId); // Redis is down: no cache, no lock, just Postgres
        }
        String lockKey = "slot:view:lock:" + slotId;
        String token = UUID.randomUUID().toString();
        Boolean won = store.orNull(() -> redis.opsForValue().setIfAbsent(lockKey, token, LOCK_TTL));
        if (Boolean.TRUE.equals(won)) {
            try {
                return rebuild(slotId);
            } finally {
                // Release only our own lock (it may have expired and been taken by someone else).
                store.orNull(() -> token.equals(redis.opsForValue().get(lockKey)) ? redis.delete(lockKey) : null);
            }
        }
        return awaitRebuild(slotId);
    }

    @Override
    public void evict(UUID slotId) {
        store.delete(slotId);
    }

    private Optional<SlotView> rebuild(UUID slotId) {
        Optional<SlotView> view = loadFromPostgres(slotId);
        if (view.isPresent()) {
            store.write(slotId, view.get(), jitteredTtl());
        } else {
            store.writeMissing(slotId, MISSING_TTL);
        }
        return view;
    }

    private Optional<SlotView> awaitRebuild(UUID slotId) {
        long deadline = System.nanoTime() + maxWait.toNanos();
        while (System.nanoTime() < deadline) {
            sleep();
            SlotViewStore.Lookup cached = store.peek(slotId);
            if (cached.hit()) {
                return decode(cached.value());
            }
            if (!cached.available()) {
                break;
            }
        }
        return loadFromPostgres(slotId); // bounded wait: never hang because a rebuild is stuck
    }

    private Optional<SlotView> loadFromPostgres(UUID slotId) {
        dbLoads.increment();
        return slots.findById(slotId);
    }

    private Optional<SlotView> decode(String value) {
        return SlotViewStore.MISSING.equals(value) ? Optional.empty() : Optional.of(store.parse(value));
    }

    private static Duration jitteredTtl() {
        double factor = 1 + ThreadLocalRandom.current().nextDouble(-JITTER, JITTER);
        return Duration.ofMillis((long) (BASE_TTL.toMillis() * factor));
    }

    private static void sleep() {
        try {
            Thread.sleep(POLL_INTERVAL);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for a cache rebuild", e);
        }
    }
}

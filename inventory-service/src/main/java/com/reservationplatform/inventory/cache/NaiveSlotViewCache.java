package com.reservationplatform.inventory.cache;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

import com.reservationplatform.inventory.slot.SlotRepository;
import com.reservationplatform.inventory.slot.SlotView;

import io.micrometer.core.instrument.Counter;

/**
 * NAIVE cache-aside ({@code demo.naive.cache-stampede=true}): read Redis; on a miss read Postgres
 * and store the result for a fixed 30 s.
 *
 * <p>The stampede: when a hot key expires (or is evicted), EVERY request that arrives before the
 * first one has refilled the cache misses too, and every one of them queries Postgres. With 1000
 * concurrent readers that is up to 1000 identical queries at once, all queuing for the 10
 * connections in the pool. Fixed TTLs make it worse: keys written together expire together.
 * Missing slots are never cached, so every request for a wrong id goes to Postgres.
 */
public class NaiveSlotViewCache implements SlotViewCache {

    private static final Duration TTL = Duration.ofSeconds(30);

    private final SlotViewStore store;
    private final SlotRepository slots;
    private final Counter dbLoads;

    NaiveSlotViewCache(SlotViewStore store, SlotRepository slots, Counter dbLoads) {
        this.store = store;
        this.slots = slots;
        this.dbLoads = dbLoads;
    }

    @Override
    public Optional<SlotView> get(UUID slotId) {
        SlotViewStore.Lookup cached = store.read(slotId);
        if (cached.hit()) {
            return Optional.of(store.parse(cached.value()));
        }
        dbLoads.increment();
        Optional<SlotView> view = slots.findById(slotId);
        if (cached.available()) {
            view.ifPresent(v -> store.write(slotId, v, TTL));
        }
        return view;
    }

    @Override
    public void evict(UUID slotId) {
        store.delete(slotId);
    }
}

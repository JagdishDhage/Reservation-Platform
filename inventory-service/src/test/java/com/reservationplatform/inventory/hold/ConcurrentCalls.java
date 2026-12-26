package com.reservationplatform.inventory.hold;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.IntFunction;

/**
 * Fires N calls as close to the same instant as possible, to maximise the chance of a race.
 *
 * <p>Every thread first waits on a shared "start gate". Only when all N threads are parked at
 * the gate is it opened, so they all hit the database together rather than one by one as
 * threads happen to be created.
 */
public final class ConcurrentCalls {

    private ConcurrentCalls() {
    }

    public static <T> List<T> run(int threads, IntFunction<T> call) throws Exception {
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch startGate = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            List<Future<T>> futures = new ArrayList<>(threads);
            for (int i = 0; i < threads; i++) {
                int index = i;
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    startGate.await();
                    return call.apply(index);
                }));
            }
            ready.await();
            startGate.countDown();

            List<T> results = new ArrayList<>(threads);
            for (Future<T> future : futures) {
                results.add(future.get());
            }
            return results;
        }
    }
}

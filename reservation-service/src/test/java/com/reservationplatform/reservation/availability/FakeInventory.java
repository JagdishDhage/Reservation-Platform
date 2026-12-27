package com.reservationplatform.reservation.availability;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import com.sun.net.httpserver.HttpServer;

/**
 * A real HTTP server (JDK) playing inventory's {@code GET /slots/{id}/availability}. The test sets
 * how slow it is, what it answers, and reads how many calls reached it and how many ran at once.
 */
final class FakeInventory implements AutoCloseable {

    private final HttpServer server;
    private final AtomicLong delayMillis = new AtomicLong();
    private final AtomicInteger available = new AtomicInteger(5);
    private final AtomicInteger status = new AtomicInteger(200);
    final AtomicInteger calls = new AtomicInteger();
    final AtomicInteger inFlight = new AtomicInteger();
    final AtomicInteger maxInFlight = new AtomicInteger();

    FakeInventory() throws IOException {
        server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.setExecutor(java.util.concurrent.Executors.newCachedThreadPool());
        server.createContext("/slots/", exchange -> {
            calls.incrementAndGet();
            maxInFlight.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
            try {
                Thread.sleep(delayMillis.get());
                String[] parts = exchange.getRequestURI().getPath().split("/");
                byte[] body = ("{\"slotId\":\"" + parts[2] + "\",\"available\":" + available.get() + "}")
                        .getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(status.get(), status.get() == 200 ? body.length : -1);
                if (status.get() == 200) {
                    try (OutputStream out = exchange.getResponseBody()) {
                        out.write(body);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (IOException e) {
                // the client gave up (timeout) and closed the connection: fine
            } finally {
                inFlight.decrementAndGet();
                exchange.close();
            }
        });
        server.start();
    }

    String baseUrl() {
        return "http://localhost:" + server.getAddress().getPort();
    }

    void slow(Duration delay) {
        delayMillis.set(delay.toMillis());
    }

    void answers(int availableSeats) {
        available.set(availableSeats);
        status.set(200);
    }

    void answersStatus(int httpStatus) {
        status.set(httpStatus);
    }

    @Override
    public void close() {
        server.stop(0);
    }
}

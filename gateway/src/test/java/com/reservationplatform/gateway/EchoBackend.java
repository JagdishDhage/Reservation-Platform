package com.reservationplatform.gateway;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

import org.springframework.test.context.DynamicPropertyRegistry;

import com.sun.net.httpserver.HttpServer;

/**
 * Stands in for inventory and reservation behind the gateway: answers every request with JSON
 * describing what it received (path and the headers the gateway is responsible for). A real HTTP
 * server on a random port, from the JDK; no mocking library.
 */
public final class EchoBackend {

    private static final HttpServer SERVER = start();

    private EchoBackend() {
    }

    /** Points both gateway routes at this backend. */
    public static void register(DynamicPropertyRegistry registry) {
        String uri = "http://localhost:" + SERVER.getAddress().getPort();
        registry.add("INVENTORY_URI", () -> uri);
        registry.add("RESERVATION_URI", () -> uri);
    }

    private static HttpServer start() {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
            server.createContext("/", exchange -> {
                String body = "{\"path\":\"" + exchange.getRequestURI().getPath() + "\","
                        + "\"userId\":" + quoted(exchange.getRequestHeaders().getFirst("X-User-Id")) + ","
                        + "\"userIdHeaders\":" + count(exchange.getRequestHeaders().get("X-User-Id")) + ","
                        + "\"traceparent\":" + quoted(exchange.getRequestHeaders().getFirst("traceparent")) + ","
                        + "\"traceparentCount\":" + exchange.getRequestHeaders().getOrDefault("traceparent", java.util.List.of()).size() + "}";
                byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, bytes.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(bytes);
                }
            });
            server.start();
            return server;
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String quoted(String value) {
        return value == null ? "null" : "\"" + value + "\"";
    }

    private static int count(java.util.List<String> values) {
        return values == null ? 0 : values.size();
    }
}

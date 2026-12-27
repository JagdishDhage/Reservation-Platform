package com.reservationplatform.reservation.reservation;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import com.reservationplatform.reservation.ReservationTestcontainers;
import com.sun.net.httpserver.HttpServer;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The HTTP contract of POST /reservations and GET /reservations/{id}. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(ReservationTestcontainers.class)
class ReservationApiTest {

    /**
     * A stand-in inventory for the availability pre-check (Phase 5): one slot id is sold out,
     * every other slot is unknown (404), so those requests go through to the saga as before.
     */
    private static final UUID SOLD_OUT_SLOT = UUID.randomUUID();
    private static final HttpServer INVENTORY = soldOutInventory();

    @DynamicPropertySource
    static void inventory(DynamicPropertyRegistry registry) {
        registry.add("reservation.inventory.base-url", () -> "http://localhost:" + INVENTORY.getAddress().getPort());
    }

    private static HttpServer soldOutInventory() {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
            server.createContext("/slots/", exchange -> {
                boolean soldOut = exchange.getRequestURI().getPath().contains(SOLD_OUT_SLOT.toString());
                byte[] body = ("{\"slotId\":\"" + SOLD_OUT_SLOT + "\",\"available\":0}").getBytes();
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(soldOut ? 200 : 404, soldOut ? body.length : -1);
                if (soldOut) {
                    exchange.getResponseBody().write(body);
                }
                exchange.close();
            });
            server.start();
            return server;
        } catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }

    @Value("${local.server.port}")
    int port;

    private final HttpClient http = HttpClient.newHttpClient();
    private final JsonMapper json = JsonMapper.builder().build();

    @Test
    void postReturns202WithLocationAndPendingThenGetReturnsIt() throws Exception {
        HttpResponse<String> created = post("key-" + UUID.randomUUID(), validBody());

        assertThat(created.statusCode()).isEqualTo(202);
        JsonNode body = json.readTree(created.body());
        assertThat(body.get("status").asString()).isEqualTo("PENDING");
        String id = body.get("id").asString();
        assertThat(created.headers().firstValue("Location")).hasValue("/reservations/" + id);

        HttpResponse<String> fetched = get("/reservations/" + id);
        assertThat(fetched.statusCode()).isEqualTo(200);
        assertThat(json.readTree(fetched.body()).get("id").asString()).isEqualTo(id);
    }

    @Test
    void missingIdempotencyKeyIs400() throws Exception {
        assertThat(post(null, validBody()).statusCode()).isEqualTo(400);
    }

    @Test
    void invalidBodyIs400() throws Exception {
        assertThat(post("key-" + UUID.randomUUID(), "{\"userId\":\"" + UUID.randomUUID() + "\"}").statusCode())
                .isEqualTo(400);
    }

    @Test
    void aSoldOutSlotIsRefusedAtOnceWith409() throws Exception {
        String body = "{\"userId\":\"" + UUID.randomUUID() + "\",\"slotId\":\"" + SOLD_OUT_SLOT + "\",\"amountCents\":2500}";

        assertThat(post("key-" + UUID.randomUUID(), body).statusCode()).isEqualTo(409);
    }

    @Test
    void unknownReservationIs404() throws Exception {
        assertThat(get("/reservations/" + UUID.randomUUID()).statusCode()).isEqualTo(404);
    }

    /** The gateway forwards the JWT's user as X-User-Id: a different userId in the body is refused. */
    @Test
    void userIdInBodyMustMatchTheGatewaysUserHeader() throws Exception {
        UUID caller = UUID.randomUUID();

        assertThat(post("key-" + UUID.randomUUID(), bodyFor(UUID.randomUUID()), caller).statusCode()).isEqualTo(403);
        assertThat(post("key-" + UUID.randomUUID(), bodyFor(caller), caller).statusCode()).isEqualTo(202);
    }

    @Test
    void onlyTheOwnerCanReadAReservationThroughTheGateway() throws Exception {
        UUID owner = UUID.randomUUID();
        String id = json.readTree(post("key-" + UUID.randomUUID(), bodyFor(owner), owner).body()).get("id").asString();

        assertThat(get("/reservations/" + id, owner).statusCode()).isEqualTo(200);
        assertThat(get("/reservations/" + id, UUID.randomUUID()).statusCode()).isEqualTo(404);
    }

    private static String validBody() {
        return bodyFor(UUID.randomUUID());
    }

    private static String bodyFor(UUID userId) {
        return "{\"userId\":\"" + userId + "\",\"slotId\":\"" + UUID.randomUUID() + "\",\"amountCents\":2500}";
    }

    private HttpResponse<String> post(String key, String body) throws Exception {
        return post(key, body, null);
    }

    private HttpResponse<String> post(String key, String body, UUID callerId) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/reservations"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body));
        if (key != null) {
            request.header("Idempotency-Key", key);
        }
        if (callerId != null) {
            request.header("X-User-Id", callerId.toString());
        }
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path) throws Exception {
        return get(path, null);
    }

    private HttpResponse<String> get(String path, UUID callerId) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path));
        if (callerId != null) {
            request.header("X-User-Id", callerId.toString());
        }
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }
}

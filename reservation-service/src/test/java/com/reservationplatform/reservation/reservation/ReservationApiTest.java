package com.reservationplatform.reservation.reservation;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

import com.reservationplatform.reservation.ReservationTestcontainers;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The HTTP contract of POST /reservations and GET /reservations/{id}. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(ReservationTestcontainers.class)
class ReservationApiTest {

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
    void unknownReservationIs404() throws Exception {
        assertThat(get("/reservations/" + UUID.randomUUID()).statusCode()).isEqualTo(404);
    }

    private static String validBody() {
        return "{\"userId\":\"" + UUID.randomUUID() + "\",\"slotId\":\"" + UUID.randomUUID() + "\",\"amountCents\":2500}";
    }

    private HttpResponse<String> post(String key, String body) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/reservations"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body));
        if (key != null) {
            request.header("Idempotency-Key", key);
        }
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).build(),
                HttpResponse.BodyHandlers.ofString());
    }
}

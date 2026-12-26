package com.reservationplatform.inventory.slot;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

import com.reservationplatform.inventory.InventoryTestcontainers;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The HTTP contract: status codes and bodies, end to end through a real server and database. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(InventoryTestcontainers.class)
class SlotApiTest {

    private final HttpClient http = HttpClient.newHttpClient();
    private final JsonMapper json = JsonMapper.builder().build();

    @Value("${local.server.port}")
    int port;

    @Test
    void createThenGetShowsFullAvailability() throws Exception {
        HttpResponse<String> created = post("/slots", "{\"capacity\": 3}");

        assertThat(created.statusCode()).isEqualTo(201);
        String id = body(created).get("id").asString();
        assertThat(created.headers().firstValue("Location")).hasValue("/slots/" + id);

        JsonNode slot = body(get("/slots/" + id));
        assertThat(slot.get("capacity").asInt()).isEqualTo(3);
        assertThat(slot.get("available").asInt()).isEqualTo(3);
        assertThat(slot.get("activeHolds").asInt()).isZero();
    }

    @Test
    void holdTheLastSeatThenTheNextRequestGets409() throws Exception {
        String id = createSlot(1);

        HttpResponse<String> first = hold(id, UUID.randomUUID());
        HttpResponse<String> second = hold(id, UUID.randomUUID());

        assertThat(first.statusCode()).isEqualTo(200);
        assertThat(body(first).get("result").asString()).isEqualTo("HELD");
        assertThat(second.statusCode()).isEqualTo(409);
        assertThat(body(second).get("result").asString()).isEqualTo("NO_SLOT");
    }

    @Test
    void retriedHoldReturnsTheSameSuccessAndTakesNoSecondSeat() throws Exception {
        String id = createSlot(2);
        UUID reservationId = UUID.randomUUID();

        hold(id, reservationId);
        HttpResponse<String> retry = hold(id, reservationId);

        assertThat(retry.statusCode()).isEqualTo(200);
        assertThat(body(retry).get("result").asString()).isEqualTo("ALREADY_HELD");
        assertThat(body(get("/slots/" + id)).get("available").asInt()).isEqualTo(1);
    }

    @Test
    void releaseGivesTheSeatBackAndASecondReleaseIsANoOp() throws Exception {
        String id = createSlot(1);
        UUID reservationId = UUID.randomUUID();
        hold(id, reservationId);

        HttpResponse<String> release = post("/slots/" + id + "/release", reservationBody(reservationId));
        HttpResponse<String> releaseAgain = post("/slots/" + id + "/release", reservationBody(reservationId));

        assertThat(body(release).get("result").asString()).isEqualTo("RELEASED");
        assertThat(body(releaseAgain).get("result").asString()).isEqualTo("NOT_HELD");
        JsonNode slot = body(get("/slots/" + id));
        assertThat(slot.get("available").asInt()).isEqualTo(1);
        assertThat(slot.get("activeHolds").asInt()).isZero();
    }

    @Test
    void unknownSlotIs404ForGetHoldAndRelease() throws Exception {
        String unknown = UUID.randomUUID().toString();

        assertThat(get("/slots/" + unknown).statusCode()).isEqualTo(404);
        assertThat(hold(unknown, UUID.randomUUID()).statusCode()).isEqualTo(404);
        assertThat(post("/slots/" + unknown + "/release", reservationBody(UUID.randomUUID())).statusCode())
                .isEqualTo(404);
    }

    @Test
    void invalidRequestsAre400() throws Exception {
        assertThat(post("/slots", "{\"capacity\": 0}").statusCode()).isEqualTo(400);
        assertThat(post("/slots", "{}").statusCode()).isEqualTo(400);
        assertThat(post("/slots/" + createSlot(1) + "/hold", "{}").statusCode()).isEqualTo(400);
    }

    private String createSlot(int capacity) throws Exception {
        return body(post("/slots", "{\"capacity\": " + capacity + "}")).get("id").asString();
    }

    private HttpResponse<String> hold(String slotId, UUID reservationId) throws Exception {
        return post("/slots/" + slotId + "/hold", reservationBody(reservationId));
    }

    private static String reservationBody(UUID reservationId) {
        return "{\"reservationId\": \"" + reservationId + "\"}";
    }

    private HttpResponse<String> get(String path) throws IOException, InterruptedException {
        return http.send(HttpRequest.newBuilder(uri(path)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> post(String path, String body) throws IOException, InterruptedException {
        return http.send(HttpRequest.newBuilder(uri(path))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(body))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private URI uri(String path) {
        return URI.create("http://localhost:" + port + path);
    }

    private JsonNode body(HttpResponse<String> response) {
        return json.readTree(response.body());
    }
}

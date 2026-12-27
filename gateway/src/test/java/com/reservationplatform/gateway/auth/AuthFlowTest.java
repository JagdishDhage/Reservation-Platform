package com.reservationplatform.gateway.auth;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.micrometer.tracing.test.autoconfigure.AutoConfigureTracing;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import com.reservationplatform.gateway.EchoBackend;
import com.reservationplatform.gateway.GatewayClient;
import com.reservationplatform.gateway.GatewayTestcontainers;

import tools.jackson.databind.JsonNode;

/** Login, JWT checks, header forwarding, refresh-token rotation and the denylist, with a real Redis. */
// Spring Boot turns tracing off in tests by default; this test is about trace propagation.
@AutoConfigureTracing
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(GatewayTestcontainers.class)
class AuthFlowTest {

    private static final String ALICE_ID = "11111111-1111-1111-1111-111111111111";

    @DynamicPropertySource
    static void backend(DynamicPropertyRegistry registry) {
        EchoBackend.register(registry);
    }

    @LocalServerPort
    int port;

    @Autowired
    StringRedisTemplate redis;

    GatewayClient client;

    @BeforeEach
    void setUp() {
        client = new GatewayClient(port);
        redis.getConnectionFactory().getConnection().serverCommands().flushAll();
    }

    @Test
    void loginReturnsATokenPairAndWrongPasswordIs401() throws Exception {
        JsonNode tokens = client.login("alice", "alice-demo-password");

        assertThat(tokens.get("accessToken").asString()).isNotBlank();
        assertThat(tokens.get("refreshToken").asString()).isNotBlank();
        assertThat(tokens.get("expiresIn").asLong()).isEqualTo(900);
        assertThat(client.post("/auth/login", Map.of("username", "alice", "password", "wrong")).statusCode()).isEqualTo(401);
        assertThat(client.post("/auth/login", Map.of("username", "mallory", "password", "x")).statusCode()).isEqualTo(401);
    }

    @Test
    void apiCallsNeedAValidAccessToken() throws Exception {
        assertThat(client.get("/slots/abc", null).statusCode()).isEqualTo(401);
        assertThat(client.get("/slots/abc", "not-a-jwt").statusCode()).isEqualTo(401);

        // A refresh token is signed by us too, but it is not an access token (typ claim).
        String refresh = client.login("alice", "alice-demo-password").get("refreshToken").asString();
        assertThat(client.get("/slots/abc", refresh).statusCode()).isEqualTo(401);
    }

    @Test
    void forwardsTheVerifiedUserIdAndDropsASpoofedOne() throws Exception {
        String access = client.login("alice", "alice-demo-password").get("accessToken").asString();

        HttpResponse<String> response = client.get("/reservations/r-1", access,
                Map.of("X-User-Id", "22222222-2222-2222-2222-222222222222"));

        assertThat(response.statusCode()).isEqualTo(200);
        JsonNode seen = GatewayClient.json(response);
        assertThat(seen.get("path").asString()).isEqualTo("/reservations/r-1");
        assertThat(seen.get("userId").asString()).isEqualTo(ALICE_ID);
        assertThat(seen.get("userIdHeaders").asInt()).isEqualTo(1);
    }

    @Test
    void operatorReplayEndpointIsNotReachableThroughTheGateway() throws Exception {
        String access = client.login("alice", "alice-demo-password").get("accessToken").asString();

        assertThat(client.post("/reservations/r-1/compensation/replay", Map.of()).statusCode()).isEqualTo(401);
        assertThat(client.postWithToken("/reservations/r-1/compensation/replay", access).statusCode()).isEqualTo(403);
    }

    @Test
    void startsATraceOrContinuesTheCallersTrace() throws Exception {
        String access = client.login("alice", "alice-demo-password").get("accessToken").asString();

        // No traceparent from the caller: OpenTelemetry starts a trace at the gateway, the backend
        // gets exactly one traceparent in it, and the response tells the caller the trace id.
        HttpResponse<String> startedResponse = client.get("/slots/s-1", access);
        JsonNode started = GatewayClient.json(startedResponse);
        assertThat(started.get("traceparentCount").asInt()).isEqualTo(1);
        // Flags: bit 0 = sampled; OpenTelemetry also sets bit 1 ("trace id is random"), so 01 or 03.
        assertThat(started.get("traceparent").asString()).matches("00-[0-9a-f]{32}-[0-9a-f]{16}-0[13]");
        assertThat(traceId(startedResponse.headers().firstValue("traceparent").orElseThrow()))
                .isEqualTo(traceId(started.get("traceparent").asString()));

        // The caller's trace is continued (same trace id), but the parent is now the gateway's
        // span, not the caller's: the gateway is a hop of its own in the trace.
        String callers = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        JsonNode kept = GatewayClient.json(client.get("/slots/s-1", access, Map.of("traceparent", callers)));
        assertThat(kept.get("traceparentCount").asInt()).isEqualTo(1);
        assertThat(traceId(kept.get("traceparent").asString())).isEqualTo("0af7651916cd43dd8448eb211c80319c");
        assertThat(kept.get("traceparent").asString()).isNotEqualTo(callers);
    }

    private static String traceId(String traceparent) {
        return traceparent.split("-")[1];
    }

    @Test
    void refreshRotatesAndTheOldRefreshTokenWorksOnlyOnce() throws Exception {
        String first = client.login("alice", "alice-demo-password").get("refreshToken").asString();

        HttpResponse<String> rotated = client.post("/auth/refresh", Map.of("refreshToken", first));
        assertThat(rotated.statusCode()).isEqualTo(200);
        String second = GatewayClient.json(rotated).get("refreshToken").asString();
        assertThat(second).isNotEqualTo(first);

        assertThat(client.post("/auth/refresh", Map.of("refreshToken", first)).statusCode()).isEqualTo(401);
        assertThat(client.post("/auth/refresh", Map.of("refreshToken", second)).statusCode()).isEqualTo(200);
    }

    @Test
    void denylistEntryLivesExactlyAsLongAsTheToken() throws Exception {
        String refresh = client.login("alice", "alice-demo-password").get("refreshToken").asString();

        client.post("/auth/logout", Map.of("refreshToken", refresh));

        List<String> keys = new ArrayList<>(redis.keys("auth:denylist:*"));
        assertThat(keys).hasSize(1);
        Duration ttl = Duration.ofSeconds(redis.getExpire(keys.get(0)));
        assertThat(ttl).isBetween(Duration.ofDays(7).minusMinutes(1), Duration.ofDays(7));
    }

    @Test
    void logoutRevokesTheRefreshToken() throws Exception {
        String refresh = client.login("alice", "alice-demo-password").get("refreshToken").asString();

        assertThat(client.post("/auth/logout", Map.of("refreshToken", refresh)).statusCode()).isEqualTo(204);
        assertThat(client.post("/auth/refresh", Map.of("refreshToken", refresh)).statusCode()).isEqualTo(401);
    }

    /** Two tabs (or a thief and the user) refresh with the same token at once: exactly one wins. */
    @Test
    void concurrentRefreshWithOneTokenHasExactlyOneWinner() throws Exception {
        String refresh = client.login("alice", "alice-demo-password").get("refreshToken").asString();
        int racers = 20;
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Integer>> results = new ArrayList<>();
        try (ExecutorService pool = Executors.newFixedThreadPool(racers)) {
            for (int i = 0; i < racers; i++) {
                results.add(pool.submit(() -> {
                    start.await();
                    return new GatewayClient(port).post("/auth/refresh", Map.of("refreshToken", refresh)).statusCode();
                }));
            }
            start.countDown();
            List<Integer> statuses = new ArrayList<>();
            for (Future<Integer> result : results) {
                statuses.add(result.get());
            }
            assertThat(statuses).containsOnly(200, 401);
            assertThat(statuses.stream().filter(s -> s == 200)).hasSize(1);
        }
    }
}

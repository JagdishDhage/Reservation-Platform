package com.reservationplatform.gateway;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.http.HttpResponse;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import tools.jackson.databind.JsonNode;

/**
 * The gateway with NO Redis at all (port 1: nothing listens there). Limits are tiny, so if rate
 * limiting were still working, the loop below would get 429s.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "spring.data.redis.host=localhost", "spring.data.redis.port=1",
        "ratelimit.per-user.requests=2", "ratelimit.per-ip.requests=2"})
class RedisDownTest {

    @DynamicPropertySource
    static void backend(DynamicPropertyRegistry registry) {
        EchoBackend.register(registry);
    }

    @LocalServerPort
    int port;

    @Test
    void startsAndIsHealthy() throws Exception {
        assertThat(new GatewayClient(port).get("/actuator/health", null).statusCode()).isEqualTo(200);
    }

    @Test
    void rateLimitingFailsOpenAndLoginAndApiCallsKeepWorking() throws Exception {
        GatewayClient client = new GatewayClient(port);
        String access = client.login("alice", "alice-demo-password").get("accessToken").asString();

        for (int i = 0; i < 10; i++) {
            assertThat(client.get("/slots/s", access).statusCode()).isEqualTo(200);
        }
    }

    @Test
    void refreshFailsClosedWith503() throws Exception {
        GatewayClient client = new GatewayClient(port);
        JsonNode tokens = client.login("alice", "alice-demo-password");

        HttpResponse<String> refresh = client.post("/auth/refresh", Map.of("refreshToken", tokens.get("refreshToken").asString()));

        assertThat(refresh.statusCode()).isEqualTo(503);
    }
}

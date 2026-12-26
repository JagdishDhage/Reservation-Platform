package com.reservationplatform.gateway.ratelimit;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.http.HttpResponse;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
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

/**
 * Small limits so the tests are quick: 3 requests per user and 8 per IP, per minute (a long period,
 * so no token refills during the test). All test requests come from one IP (127.0.0.1).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "ratelimit.per-user.requests=3", "ratelimit.per-user.period=60s",
        "ratelimit.per-ip.requests=8", "ratelimit.per-ip.period=60s"})
@Import(GatewayTestcontainers.class)
class RateLimitTest {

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
    void oneUserIsLimitedWithRetryAfterWhileAnotherUserIsNot() throws Exception {
        String alice = client.login("alice", "alice-demo-password").get("accessToken").asString();
        String bob = client.login("bob", "bob-demo-password").get("accessToken").asString();

        for (int i = 0; i < 3; i++) {
            assertThat(client.get("/slots/s", alice).statusCode()).isEqualTo(200);
        }
        HttpResponse<String> refused = client.get("/slots/s", alice);

        assertThat(refused.statusCode()).isEqualTo(429);
        long retryAfter = Long.parseLong(refused.headers().firstValue("Retry-After").orElseThrow());
        assertThat(retryAfter).isBetween(1L, 60L);
        assertThat(refused.body()).contains("per-user");
        assertThat(client.get("/slots/s", bob).statusCode()).isEqualTo(200);
    }

    @Test
    void oneIpIsLimitedAcrossAllItsUsers() throws Exception {
        // 3 logins + 5 API calls = 8 requests from this IP: the whole IP budget.
        String alice = client.login("alice", "alice-demo-password").get("accessToken").asString();
        String bob = client.login("bob", "bob-demo-password").get("accessToken").asString();
        String carol = client.login("carol", "carol-demo-password").get("accessToken").asString();
        for (String token : new String[] {alice, alice, bob, bob, carol}) {
            assertThat(client.get("/slots/s", token).statusCode()).isEqualTo(200);
        }

        HttpResponse<String> refused = client.get("/slots/s", carol);

        assertThat(refused.statusCode()).isEqualTo(429);
        assertThat(refused.headers().firstValue("Retry-After")).isPresent();
        assertThat(refused.body()).contains("per-IP");
        // Login is limited per IP too: that is what slows down password guessing.
        assertThat(client.post("/auth/login", Map.of("username", "alice", "password", "x")).statusCode()).isEqualTo(429);
    }
}

package com.reservationplatform.gateway;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Phase 0 smoke test for the gateway. The gateway has no Postgres by design (it owns only
 * Redis), so this test proves the equivalent: it boots against a REAL Redis 7, uses it, and its
 * health endpoint reports UP.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class GatewaySmokeTest {

    // name = "redis" tells Spring Boot which connection details to build from this
    // generic container (there is no Redis-specific container class needed).
    @Container
    @ServiceConnection(name = "redis")
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @Autowired
    StringRedisTemplate redisTemplate;

    @Value("${local.server.port}")
    int port;

    @Test
    void readsAndWritesItsRedis() {
        redisTemplate.opsForValue().set("smoke", "ok");

        assertThat(redisTemplate.opsForValue().get("smoke")).isEqualTo("ok");
    }

    /**
     * Since Phase 4 Redis is NOT part of the gateway's health: rate limiting fails open, so a
     * Redis outage must not mark the gateway DOWN (see application.yml).
     */
    @Test
    void healthEndpointReportsUpWithoutDependingOnRedis() throws IOException, InterruptedException {
        HttpResponse<String> response = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/health")).build(),
                HttpResponse.BodyHandlers.ofString());

        // 200 means overall UP: Spring returns 503 when any component is DOWN.
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).doesNotContain("\"redis\"");
    }
}

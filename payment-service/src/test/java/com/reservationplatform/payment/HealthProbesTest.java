package com.reservationplatform.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.test.annotation.DirtiesContext;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.redpanda.RedpandaContainer;

/**
 * Phase 7: the two health groups Kubernetes calls (infra/k8s probes), checked by stopping the
 * database for real.
 *
 * <ul>
 *   <li>readiness ({@code /actuator/health/readiness}) includes the database: with Postgres gone
 *       the pod must answer 503, so Kubernetes stops sending it work.</li>
 *   <li>liveness ({@code /actuator/health/liveness}) does NOT: the JVM is fine, so the pod must NOT
 *       be restarted. A restart cannot bring the database back.</li>
 * </ul>
 *
 * <p>Uses its OWN Postgres (not {@link PaymentTestcontainers}): the test stops it, and the shared
 * one is reused by every other test class. {@code @DirtiesContext} closes this context afterwards.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        // Fail a health check's connection attempt in 2 s, not Hikari's default 30 s.
        properties = "spring.datasource.hikari.connection-timeout=2000")
@DirtiesContext
class HealthProbesTest {

    @TestConfiguration(proxyBeanMethods = false)
    static class OwnContainers {

        @Bean
        @ServiceConnection
        PostgreSQLContainer postgres() {
            return new PostgreSQLContainer("postgres:16-alpine")
                    .withDatabaseName("payment").withUsername("payment").withPassword("payment");
        }

        @Bean
        @ServiceConnection
        RedpandaContainer redpanda() {
            return new RedpandaContainer("redpandadata/redpanda:v26.1.22");
        }
    }

    @Autowired
    PostgreSQLContainer postgres;

    @Value("${local.server.port}")
    int port;

    private final HttpClient http = HttpClient.newHttpClient();

    @Test
    void databaseOutageMakesThePodNotReadyButNeverRestartsIt() throws Exception {
        assertThat(get("/actuator/health/liveness").statusCode()).isEqualTo(200);
        HttpResponse<String> ready = get("/actuator/health/readiness");
        assertThat(ready.statusCode()).isEqualTo(200);
        assertThat(ready.body()).contains("\"db\":{\"status\":\"UP\"}");
        // Liveness looks at the app's own state only.
        assertThat(get("/actuator/health/liveness").body()).doesNotContain("\"db\"");

        postgres.stop();

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            HttpResponse<String> notReady = get("/actuator/health/readiness");
            assertThat(notReady.statusCode()).as("readiness with the database down").isEqualTo(503);
            assertThat(notReady.body()).contains("\"db\":{\"status\":\"DOWN\"");
        });
        assertThat(get("/actuator/health/liveness").statusCode()).as("liveness with the database down").isEqualTo(200);
    }

    private HttpResponse<String> get(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .timeout(Duration.ofSeconds(10)).build(), HttpResponse.BodyHandlers.ofString());
    }
}

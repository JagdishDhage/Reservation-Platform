package com.reservationplatform.notification;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Phase 0 smoke test: the service boots against a REAL Postgres 16 (no H2, no mocks),
 * Flyway applies its migrations, and /actuator/health reports UP.
 *
 * <p>{@code @ServiceConnection} points the app's DataSource at the container, replacing the
 * localhost URL in application.yml. Nothing else in the app knows it is under test.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class NotificationServiceSmokeTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16-alpine")
            .withDatabaseName("notification")
            .withUsername("notification")
            .withPassword("notification");

    @Autowired
    JdbcClient jdbc;

    @Value("${local.server.port}")
    int port;

    @Test
    void connectsToItsOwnDatabaseAsItsOwnUser() {
        String database = jdbc.sql("SELECT current_database()").query(String.class).single();
        String user = jdbc.sql("SELECT current_user").query(String.class).single();

        assertThat(database).isEqualTo("notification");
        assertThat(user).isEqualTo("notification");
    }

    @Test
    void flywayCreatedTheInboxTableButNoOutbox() {
        List<String> tables = jdbc.sql("""
                        SELECT table_name FROM information_schema.tables
                        WHERE table_schema = 'public'
                        """)
                .query(String.class).list();

        // Pure consumer: it never publishes, so an outbox here would be dead weight.
        assertThat(tables).contains("processed_message", "flyway_schema_history");
        assertThat(tables).doesNotContain("outbox");
    }

    @Test
    void healthEndpointReportsUpIncludingTheDatabase() throws IOException, InterruptedException {
        HttpResponse<String> response = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/health")).build(),
                HttpResponse.BodyHandlers.ofString());

        // 200 means overall UP: Spring returns 503 when any component is DOWN.
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("\"db\":{\"status\":\"UP\"}");
    }
}

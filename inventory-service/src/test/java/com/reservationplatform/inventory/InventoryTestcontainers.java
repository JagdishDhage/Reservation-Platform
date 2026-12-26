package com.reservationplatform.inventory;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Real Postgres 16 and real Redis 7 for tests (no H2, no mocks).
 *
 * <p>Declared as beans: Spring starts them with the application context and reuses that
 * context (and so the containers) across every test class with the same configuration.
 * Tests stay independent by each creating their own slot with a random id.
 */
@TestConfiguration(proxyBeanMethods = false)
public class InventoryTestcontainers {

    @Bean
    @ServiceConnection
    PostgreSQLContainer postgres() {
        return new PostgreSQLContainer("postgres:16-alpine")
                .withDatabaseName("inventory")
                .withUsername("inventory")
                .withPassword("inventory");
    }

    /** Only the Redis lock experiment uses this. */
    @Bean
    @ServiceConnection(name = "redis")
    GenericContainer<?> redis() {
        return new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);
    }
}

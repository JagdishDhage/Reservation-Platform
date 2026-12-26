package com.reservationplatform.inventory;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.redpanda.RedpandaContainer;

/**
 * Real Postgres 16, Redis 7 and Redpanda for tests (no H2, no mocks, no embedded Kafka).
 *
 * <p>Declared as beans: Spring starts them with the application context and reuses that
 * context (and so the containers) across every test class with the same configuration.
 * Tests stay independent by each creating their own data with random ids.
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

    /** Same image as docker-compose. Boot points spring.kafka.bootstrap-servers at it. */
    @Bean
    @ServiceConnection
    RedpandaContainer redpanda() {
        return new RedpandaContainer("redpandadata/redpanda:v26.1.22");
    }
}

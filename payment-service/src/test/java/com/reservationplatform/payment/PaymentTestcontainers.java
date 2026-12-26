package com.reservationplatform.payment;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.redpanda.RedpandaContainer;

/**
 * Real Postgres 16 and Redpanda for tests (no H2, no mocks). Declared as beans, so every test
 * class with the same configuration shares one context and one set of containers.
 */
@TestConfiguration(proxyBeanMethods = false)
public class PaymentTestcontainers {

    @Bean
    @ServiceConnection
    PostgreSQLContainer postgres() {
        return new PostgreSQLContainer("postgres:16-alpine")
                .withDatabaseName("payment")
                .withUsername("payment")
                .withPassword("payment");
    }

    @Bean
    @ServiceConnection
    RedpandaContainer redpanda() {
        return new RedpandaContainer("redpandadata/redpanda:v26.1.22");
    }
}

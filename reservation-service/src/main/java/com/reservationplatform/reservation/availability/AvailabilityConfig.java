package com.reservationplatform.reservation.availability;

import java.net.http.HttpClient;
import java.time.Duration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.bulkhead.BulkheadRegistry;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.micrometer.tagged.TaggedBulkheadMetrics;
import io.github.resilience4j.micrometer.tagged.TaggedCircuitBreakerMetrics;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * Wires the availability pre-check. {@code demo.naive.cascading-failure} picks the naive client
 * (no timeout, no breaker, no bulkhead) or the resilient one.
 *
 * <p>Metrics (at /actuator/metrics): {@code resilience4j.circuitbreaker.state},
 * {@code resilience4j.circuitbreaker.calls}, {@code resilience4j.bulkhead.available.concurrent.calls},
 * and our {@code reservation.availability.fallback{reason}}.
 */
@Configuration
public class AvailabilityConfig {

    private static final Logger log = LoggerFactory.getLogger(AvailabilityConfig.class);
    static final String INVENTORY = "inventory";

    @Bean
    CircuitBreakerRegistry circuitBreakerRegistry(MeterRegistry meters,
                                                  @Value("${reservation.inventory.breaker.window:20}") int window,
                                                  @Value("${reservation.inventory.breaker.minimum-calls:10}") int minimumCalls,
                                                  @Value("${reservation.inventory.breaker.failure-rate:50}") float failureRate,
                                                  @Value("${reservation.inventory.breaker.open-for:5s}") Duration openFor,
                                                  @Value("${reservation.inventory.breaker.half-open-calls:3}") int halfOpenCalls) {
        CircuitBreakerRegistry registry = CircuitBreakerRegistry.of(CircuitBreakerConfig.custom()
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(window)
                .minimumNumberOfCalls(minimumCalls)
                .failureRateThreshold(failureRate)
                .waitDurationInOpenState(openFor)
                .permittedNumberOfCallsInHalfOpenState(halfOpenCalls)
                // Without this the breaker only leaves OPEN when the next call arrives; with it, the
                // state metric shows HALF_OPEN on time, which makes the demo readable.
                .automaticTransitionFromOpenToHalfOpenEnabled(true)
                // An unknown slot is a normal answer, not a sign that inventory is sick.
                .ignoreExceptions(HttpClientErrorException.NotFound.class)
                .build());
        TaggedCircuitBreakerMetrics.ofCircuitBreakerRegistry(registry).bindTo(meters);
        return registry;
    }

    @Bean
    BulkheadRegistry bulkheadRegistry(MeterRegistry meters,
                                      @Value("${reservation.inventory.bulkhead.max-concurrent-calls:20}") int maxConcurrent) {
        BulkheadRegistry registry = BulkheadRegistry.of(BulkheadConfig.custom()
                .maxConcurrentCalls(maxConcurrent)
                .maxWaitDuration(Duration.ZERO) // never queue: waiting is exactly what we want to avoid
                .build());
        TaggedBulkheadMetrics.ofBulkheadRegistry(registry).bindTo(meters);
        return registry;
    }

    @Bean
    SlotAvailability slotAvailability(@Value("${demo.naive.cascading-failure:false}") boolean naive,
                                      @Value("${reservation.inventory.base-url}") String baseUrl,
                                      @Value("${reservation.inventory.timeout:500ms}") Duration timeout,
                                      CircuitBreakerRegistry breakers, BulkheadRegistry bulkheads,
                                      MeterRegistry meters, RestClient.Builder restClients) {
        if (naive) {
            log.warn("DEMO MODE: naive availability check. No timeout: a slow inventory WILL tie up reservation's threads.");
            return new NaiveSlotAvailability(new InventoryHttpClient(restClient(restClients, baseUrl, null)));
        }
        CircuitBreaker breaker = breakers.circuitBreaker(INVENTORY);
        breaker.getEventPublisher().onStateTransition(event -> log.warn("Circuit breaker '{}': {}",
                event.getCircuitBreakerName(), event.getStateTransition()));
        Bulkhead bulkhead = bulkheads.bulkhead(INVENTORY);
        return new ResilientSlotAvailability(new InventoryHttpClient(restClient(restClients, baseUrl, timeout)), bulkhead, breaker,
                meters);
    }

    /**
     * JDK HttpClient; {@code timeout == null} means none at all (the naive client). Built from
     * Spring's {@code RestClient.Builder} (Phase 6): that builder is observed, so each call gets a
     * client span and sends the {@code traceparent} header to inventory-service.
     */
    static RestClient restClient(RestClient.Builder builder, String baseUrl, Duration timeout) {
        HttpClient.Builder http = HttpClient.newBuilder();
        if (timeout != null) {
            http.connectTimeout(timeout);
        }
        JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(http.build());
        if (timeout != null) {
            factory.setReadTimeout(timeout);
        }
        return builder.clone().baseUrl(baseUrl).requestFactory(factory).build();
    }
}

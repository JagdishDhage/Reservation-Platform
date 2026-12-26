package com.reservationplatform.gateway.ratelimit;

import java.time.Duration;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.data.redis.autoconfigure.DataRedisConnectionDetails;
import org.springframework.boot.security.autoconfigure.web.servlet.SecurityFilterProperties;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RateLimitConfig {

    /** Same Redis as Spring Data Redis (host/port from spring.data.redis, or Testcontainers in tests). */
    @Bean(destroyMethod = "close")
    LazyRedisConnection rateLimitRedis(DataRedisConnectionDetails redis,
                                       @Value("${ratelimit.redis-timeout:200ms}") Duration timeout) {
        DataRedisConnectionDetails.Standalone standalone = redis.getStandalone();
        return new LazyRedisConnection(standalone.getHost(), standalone.getPort(), timeout);
    }

    @Bean
    RateLimiter rateLimiter(LazyRedisConnection rateLimitRedis,
                            @Value("${ratelimit.redis-timeout:200ms}") Duration timeout) {
        return new RateLimiter(rateLimitRedis, timeout);
    }

    /** Ordered right after Spring Security's filter chain, so the authenticated user is known. */
    @Bean
    FilterRegistrationBean<RateLimitFilter> rateLimitFilter(RateLimiter limiter, RateLimitProperties limits) {
        FilterRegistrationBean<RateLimitFilter> registration = new FilterRegistrationBean<>(new RateLimitFilter(limiter, limits));
        registration.setOrder(SecurityFilterProperties.DEFAULT_FILTER_ORDER + 1);
        return registration;
    }
}

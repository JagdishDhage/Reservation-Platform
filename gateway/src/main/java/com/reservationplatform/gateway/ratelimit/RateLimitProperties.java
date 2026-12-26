package com.reservationplatform.gateway.ratelimit;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Two token buckets per request: one per user (strict) and one per client IP (looser, because at a
 * tournament venue many players share one NAT address and so one IP).
 *
 * @param perUser  requests one logged-in user may make per period
 * @param perIp    requests one IP address may make per period, all users together
 */
@ConfigurationProperties("ratelimit")
public record RateLimitProperties(Limit perUser, Limit perIp) {

    public record Limit(long requests, Duration period) {
    }
}

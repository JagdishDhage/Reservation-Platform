package com.reservationplatform.reservation.idempotency;

import java.time.Duration;

import org.springframework.boot.data.redis.autoconfigure.LettuceClientConfigurationBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import io.lettuce.core.ClientOptions;
import io.lettuce.core.SocketOptions;

/**
 * When Redis is down, fail at once instead of waiting. By default Lettuce queues commands while
 * it reconnects, so every request would sit out the full command timeout. REJECT_COMMANDS makes a
 * disconnected client throw immediately; IdempotencyGuard catches that and relies on the Postgres
 * unique constraint.
 */
@Configuration
public class RedisFailFastConfig {

    @Bean
    LettuceClientConfigurationBuilderCustomizer failFastWhenRedisIsDown() {
        return builder -> builder.clientOptions(ClientOptions.builder()
                .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
                .socketOptions(SocketOptions.builder().connectTimeout(Duration.ofMillis(500)).build())
                .build());
    }
}

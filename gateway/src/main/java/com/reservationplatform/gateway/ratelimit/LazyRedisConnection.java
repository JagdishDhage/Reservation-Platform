package com.reservationplatform.gateway.ratelimit;

import java.time.Duration;
import java.time.Instant;

import io.lettuce.core.ClientOptions;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.SocketOptions;
import io.lettuce.core.TimeoutOptions;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.codec.RedisCodec;
import io.lettuce.core.codec.StringCodec;

/**
 * Bucket4j needs a raw Lettuce connection (String keys, byte[] values). Opened on first use, not
 * at startup, so the gateway starts and serves even while Redis is down. After a failed attempt
 * it waits a few seconds before trying again, so an outage does not add a connect timeout to
 * every request. Once connected, Lettuce reconnects by itself after a drop.
 */
class LazyRedisConnection implements AutoCloseable {

    private static final Duration RETRY_PAUSE = Duration.ofSeconds(3);

    private final RedisClient client;
    private StatefulRedisConnection<String, byte[]> connection;
    private Instant nextAttempt = Instant.MIN;

    LazyRedisConnection(String host, int port, Duration timeout) {
        this.client = RedisClient.create(RedisURI.builder().withHost(host).withPort(port).withTimeout(timeout).build());
        this.client.setOptions(ClientOptions.builder()
                // While disconnected, fail at once instead of queueing commands until a timeout.
                .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
                .socketOptions(SocketOptions.builder().connectTimeout(timeout).build())
                .timeoutOptions(TimeoutOptions.enabled(timeout))
                .build());
    }

    synchronized StatefulRedisConnection<String, byte[]> get() {
        if (connection != null) {
            return connection;
        }
        if (Instant.now().isBefore(nextAttempt)) {
            throw new IllegalStateException("Redis unreachable; next connection attempt after " + nextAttempt);
        }
        try {
            connection = client.connect(RedisCodec.of(StringCodec.UTF8, ByteArrayCodec.INSTANCE));
            return connection;
        } catch (RuntimeException e) {
            nextAttempt = Instant.now().plus(RETRY_PAUSE);
            throw e;
        }
    }

    @Override
    public synchronized void close() {
        if (connection != null) {
            connection.close();
        }
        client.shutdown();
    }
}

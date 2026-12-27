package com.reservationplatform.reservation.reservation;

import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * Phase 6: gauge {@code reservations{status, terminal}}, the number of reservations in each status,
 * read from Postgres (the source of truth), not counted in memory. A counter in memory would reset
 * on restart and differ per replica; a count from the table is always the real answer.
 *
 * <p>The count runs on a schedule (every 10 s by default), not when the gauge is read, so a metrics
 * scrape never waits on the database. The {@code GROUP BY status} scans the table; fine at demo
 * sizes. At scale, an index on status or a counters table updated with each transition would do.
 */
public class ReservationStatusMetrics {

    private static final Logger log = LoggerFactory.getLogger(ReservationStatusMetrics.class);

    private final JdbcClient jdbc;
    private final Map<ReservationStatus, AtomicLong> counts = new EnumMap<>(ReservationStatus.class);

    public ReservationStatusMetrics(JdbcClient jdbc, MeterRegistry meters) {
        this.jdbc = jdbc;
        for (ReservationStatus status : ReservationStatus.values()) {
            AtomicLong count = new AtomicLong();
            counts.put(status, count);
            Gauge.builder("reservations", count, AtomicLong::get)
                    .description("Reservations by status (counted in Postgres)")
                    .tag("status", status.name())
                    .tag("terminal", String.valueOf(status.isTerminal()))
                    .register(meters);
        }
    }

    @Scheduled(fixedDelayString = "${reservation.metrics.status-refresh:10s}", initialDelayString = "5s")
    public void refresh() {
        try {
            Map<ReservationStatus, Long> fresh = new EnumMap<>(ReservationStatus.class);
            jdbc.sql("SELECT status, count(*) AS n FROM reservation GROUP BY status")
                    .query((rs, row) -> fresh.put(ReservationStatus.valueOf(rs.getString("status")), rs.getLong("n")))
                    .list();
            counts.forEach((status, count) -> count.set(fresh.getOrDefault(status, 0L)));
        } catch (DataAccessException e) {
            // Keep the last known values; a metrics refresh must never break anything else.
            log.warn("Could not count reservations by status: {}", e.getMessage());
        }
    }
}

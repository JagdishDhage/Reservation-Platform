package com.reservationplatform.reservation.reservation;

/**
 * Saves a new PENDING reservation and gets {@code ReservationRequested} to inventory.
 * <ul>
 *   <li>{@link OutboxReservationCreator}: the FIX (transactional outbox), the default.</li>
 *   <li>{@link NaiveDualWriteReservationCreator}: the bug (save, then send), enabled with
 *       {@code demo.naive.dual-write=true}.</li>
 * </ul>
 */
public interface ReservationCreator {

    ReservationView create(NewReservation reservation);
}

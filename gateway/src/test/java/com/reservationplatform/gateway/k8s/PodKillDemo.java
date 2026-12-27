package com.reservationplatform.gateway.k8s;

import static com.reservationplatform.gateway.k8s.K8sDemoSupport.applyAndWait;
import static com.reservationplatform.gateway.k8s.K8sDemoSupport.awaitRestartedAndReady;
import static com.reservationplatform.gateway.k8s.K8sDemoSupport.crashContainer;
import static com.reservationplatform.gateway.k8s.K8sDemoSupport.followToTheEnd;
import static com.reservationplatform.gateway.k8s.K8sDemoSupport.onePod;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;

import org.junit.jupiter.api.Test;

import com.reservationplatform.gateway.k8s.K8sDemoSupport.Outcome;
import com.reservationplatform.gateway.k8s.K8sDemoSupport.TrafficRun;

/**
 * {@code make demo-pod-kill} (Phase 7): pods crash in the middle of sagas; every saga still finishes.
 *
 * <p>Timeline, with k6 creating 20 reservations per second through the gateway:
 * <ul>
 *   <li>20 s: the JVM of one of the two reservation-service pods (the saga orchestrator) is killed
 *       with SIGKILL: no shutdown hook, no graceful shutdown, nothing flushed. Kubernetes restarts
 *       the container in the same pod.</li>
 *   <li>40 s: the JVM of the only payment-service pod is killed the same way.</li>
 * </ul>
 *
 * <p>Why SIGKILL and not {@code kubectl delete pod --force}: a deleted pod is removed from the
 * Service and still gets a stop signal, so it leaves politely. A crashed JVM gives no warning:
 * whatever it was doing (a request, a transaction, an outbox batch, a Kafka record) is cut off.
 * The kubelet notices the exit right away, marks the pod not ready (the Service stops routing to
 * it) and restarts the container in the same pod.
 *
 * <p>Why the sagas survive: each step's next event was written to the outbox in the same
 * transaction as the step itself, so whatever a dead pod had committed but not yet published is
 * still in Postgres. The other reservation pod's publisher (or the replacement payment pod's)
 * picks those rows up. Kafka keeps the events a dead consumer had not committed and hands them to
 * the next one; the inbox ({@code processed_message}) drops any it already applied.
 *
 * <p>The client side: a request that was inside the killed pod gets no answer. k6 retries such a
 * POST once with the same Idempotency-Key, as a real client should.
 *
 * <p>Payments never fail in this run (FAIL_RATE=0), so the expected final status is CONFIRMED.
 * Not a {@code *Test}: it needs the k3d cluster ({@code make k3d-up}).
 */
class PodKillDemo {

    private static final int DURATION_S = 90;
    private static final int RATE = 20;
    private static final int KILL_RESERVATION_AT_S = 20;
    private static final int KILL_PAYMENT_AT_S = 40;

    @Test
    void sagasFinishWhenPodsDieMidway() throws Exception {
        System.out.printf("%n=== POD KILL: applying infra/k8s/local and waiting for it ===%n");
        applyAndWait("local");

        TrafficRun run = TrafficRun.start("pod-kill", "fixed", DURATION_S, RATE, true);
        run.event("traffic started");

        run.sleepUntilSecond(KILL_RESERVATION_AT_S);
        String reservationPod = onePod("reservation-service");
        run.event("SIGKILL to the JVM of " + reservationPod);
        int reservationRestarts = crashContainer(reservationPod);

        run.sleepUntilSecond(KILL_PAYMENT_AT_S);
        String paymentPod = onePod("payment-service");
        run.event("SIGKILL to the JVM of " + paymentPod);
        int paymentRestarts = crashContainer(paymentPod);

        awaitRestartedAndReady(reservationPod, reservationRestarts, Duration.ofMinutes(3));
        run.event(reservationPod + ": container restarted and ready again");
        awaitRestartedAndReady(paymentPod, paymentRestarts, Duration.ofMinutes(3));
        run.event(paymentPod + ": container restarted and ready again");

        int k6Exit = run.awaitExit();
        run.event("traffic stopped (k6 exit code " + k6Exit + ")");

        Outcome outcome = followToTheEnd(run.accepted, run.slotId(), Duration.ofMinutes(3));
        print(run, outcome);

        assertThat(outcome.notFinished()).as("sagas not finished 3 minutes after the traffic").isZero();
        assertThat(outcome.count("CONFIRMED")).as("every accepted reservation confirmed")
                .isEqualTo(run.accepted.size());
        assertThat(outcome.invariantHolds()).as("available + activeHolds == capacity").isTrue();
    }

    private static void print(TrafficRun run, Outcome outcome) {
        System.out.printf("%n=== POD KILL: %d POST/s + 10 GET/s through the gateway for %d s ===%n%n", RATE,
                run.durationSeconds);
        run.printFailureTimeline();
        System.out.println();
        System.out.printf("Failed requests (first attempt): POST /reservations %d, GET /slots/{id} %d%n",
                run.totalFailedReserve(), run.totalFailedRead());
        System.out.printf("Failed POSTs retried with the same Idempotency-Key: %d succeeded, %d still failed%n",
                run.retryOk.get(), run.failedAfterRetry.get());
        System.out.printf("Accepted reservations (distinct ids): %d -> final statuses %s, not finished after 3 min: %d%n",
                run.accepted.size(), outcome.statuses(), outcome.notFinished());
        System.out.printf("Slot: available %d + activeHolds %d == capacity %d: %s; seats held %d vs accepted %d%n%n",
                outcome.available(), outcome.activeHolds(), outcome.capacity(), outcome.invariantHolds(),
                outcome.activeHolds(), run.accepted.size());
        System.out.println("Read it: a request fails only if it was inside the crashed reservation JVM at that moment");
        System.out.println("(each takes ~15 ms, so usually none is); the kubelet takes the pod out of the Service as");
        System.out.println("soon as the container exits. A failed POST is retried with the same Idempotency-Key and");
        System.out.println("lands on the other pod, without creating a second reservation. Every accepted");
        System.out.println("reservation still reached CONFIRMED: what a crashed JVM had committed (outbox rows) was");
        System.out.println("published by the other reservation pod or after the restart, and Kafka redelivered what the");
        System.out.println("crashed payment JVM had not committed. If seats held > accepted, a request was stored but");
        System.out.println("its answer was lost and its retry failed too: the reservation exists, the client never heard.");
        System.out.println();
    }
}

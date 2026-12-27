package com.reservationplatform.gateway.k8s;

import static com.reservationplatform.gateway.k8s.K8sDemoSupport.applyAndWait;
import static com.reservationplatform.gateway.k8s.K8sDemoSupport.followToTheEnd;
import static com.reservationplatform.gateway.k8s.K8sDemoSupport.kubectl;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.reservationplatform.gateway.k8s.K8sDemoSupport.Outcome;
import com.reservationplatform.gateway.k8s.K8sDemoSupport.TrafficRun;

/**
 * {@code make demo-rolling-update} (Phase 7): every Deployment on the request path is rolled
 * (all pods replaced, one by one) while k6 sends steady traffic through the gateway.
 *
 * <ul>
 *   <li>{@code -Drolling.demo.mode=naive}: infra/k8s/local-naive, no probes and no preStop pause.</li>
 *   <li>{@code -Drolling.demo.mode=fixed}: infra/k8s/local, startup/readiness/liveness probes,
 *       maxUnavailable 0, a 10 s preStop pause and Spring's graceful shutdown.</li>
 * </ul>
 *
 * <p>Timeline: traffic starts; at 15 s {@code kubectl rollout restart} for gateway,
 * inventory-service and reservation-service at once (a release of all three); traffic goes on
 * until 150 s. Then every accepted reservation is followed to its final status.
 *
 * <p>{@code rollout restart} replaces the pods with identical ones. For Kubernetes that is the
 * same work as a new image version, without having to build one.
 *
 * <p>Not a {@code *Test}: it needs the k3d cluster ({@code make k3d-up}).
 */
class RollingUpdateDemo {

    private static final int DURATION_S = 150;
    private static final int ROLL_AT_S = 15;
    private static final int RATE = 20;
    private static final List<String> ROLLED = List.of("gateway", "inventory-service", "reservation-service");

    @Test
    void rollEveryRequestPathDeploymentUnderLoad() throws Exception {
        String mode = System.getProperty("rolling.demo.mode", "fixed");
        boolean naive = mode.equals("naive");

        System.out.printf("%n=== ROLLING UPDATE (%s): applying infra/k8s/%s and waiting for it ===%n", mode,
                naive ? "local-naive" : "local");
        applyAndWait(naive ? "local-naive" : "local");

        TrafficRun run = TrafficRun.start("rolling-update", mode, DURATION_S, RATE, false);
        run.event("traffic started");
        run.sleepUntilSecond(ROLL_AT_S);
        run.event("kubectl rollout restart " + String.join(", ", ROLLED));
        kubectl(command("rollout", "restart"));
        for (String deployment : ROLLED) {
            kubectl("rollout", "status", "deployment/" + deployment, "--timeout=300s");
            run.event(deployment + ": rollout finished (all pods replaced)");
        }
        int k6Exit = run.awaitExit();
        run.event("traffic stopped (k6 exit code " + k6Exit + ")");

        Outcome outcome = followToTheEnd(run.accepted, run.slotId(), Duration.ofMinutes(3));
        print(mode, run, outcome);

        assertThat(outcome.notFinished()).as("sagas not finished 3 minutes after the traffic").isZero();
        assertThat(outcome.invariantHolds()).as("available + activeHolds == capacity").isTrue();
        if (!naive) {
            assertThat(run.totalFailedReserve() + run.totalFailedRead()).as("failed requests during the rollout").isZero();
        }
    }

    private static String[] command(String... verb) {
        List<String> args = new java.util.ArrayList<>(List.of(verb));
        ROLLED.forEach(d -> args.add("deployment/" + d));
        return args.toArray(String[]::new);
    }

    private static void print(String mode, TrafficRun run, Outcome outcome) {
        System.out.printf("%n=== ROLLING UPDATE (%s): %d POST/s + 10 GET/s through the gateway for %d s ===%n%n",
                mode, RATE, run.durationSeconds);
        run.printFailureTimeline();
        System.out.println();
        System.out.printf("Failed requests: POST /reservations %d, GET /slots/{id} %d%n",
                run.totalFailedReserve(), run.totalFailedRead());
        System.out.printf("Accepted reservations: %d -> final statuses %s, not finished after 3 min: %d%n",
                run.accepted.size(), outcome.statuses(), outcome.notFinished());
        System.out.printf("Slot: available %d + activeHolds %d == capacity %d: %s%n%n", outcome.available(),
                outcome.activeHolds(), outcome.capacity(), outcome.invariantHolds());
        if (mode.equals("naive")) {
            System.out.println("Read it: without a readiness probe a new pod gets traffic as soon as its process starts,");
            System.out.println("before Spring listens (\"no answer\" = connection refused), and the old pods are removed");
            System.out.println("at once. Without the preStop pause, a stopping pod still gets requests for a moment.");
        } else {
            System.out.println("Read it: each new pod got traffic only once its readiness probe passed, an old pod was");
            System.out.println("removed only after a new one was ready (maxUnavailable 0), and every stopping pod waited");
            System.out.println("10 s (preStop) and then finished its in-flight requests (graceful shutdown).");
        }
        System.out.println();
    }
}

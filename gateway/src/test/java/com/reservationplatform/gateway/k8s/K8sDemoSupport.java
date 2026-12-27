package com.reservationplatform.gateway.k8s;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Shared plumbing for the Phase 7 Kubernetes demos ({@link RollingUpdateDemo}, {@link PodKillDemo}).
 *
 * <p>Split of work: k6 ({@code loadtest/k8s-traffic.js}) sends the traffic and logs one line per
 * accepted or failed request; this class starts k6, runs kubectl at the planned seconds, and
 * afterwards follows every accepted reservation through the gateway until it reaches a final
 * status. k6 cannot run kubectl, and make cannot run two things at once on Windows and Linux
 * alike, hence a small Java runner, like the other demos.
 *
 * <p>kubectl always gets {@code --context k3d-reservation-platform}, so the demo can never touch
 * another cluster that happens to be the current context.
 */
final class K8sDemoSupport {

    /** Maven runs tests in the module folder (gateway/); kubectl and k6 paths are from the repo root. */
    static final Path ROOT = Path.of("..").toAbsolutePath().normalize();
    static final String CONTEXT = "k3d-reservation-platform";
    static final String NAMESPACE = "reservation-platform";
    static final String GATEWAY = "http://localhost:8080";
    static final List<String> DEPLOYMENTS = List.of(
            "gateway", "inventory-service", "reservation-service", "payment-service", "notification-service");
    static final Set<String> FINAL_STATUSES =
            Set.of("CONFIRMED", "CANCELLED", "REJECTED_NO_SLOT", "EXPIRED", "COMPENSATION_FAILED");

    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private static final JsonMapper JSON = JsonMapper.builder().build();

    private K8sDemoSupport() {
    }

    // ---- kubectl -------------------------------------------------------------------------

    static void kubectl(String... args) {
        Process process = start(kubectlCommand(args), true);
        if (waitFor(process) != 0) {
            throw new IllegalStateException("kubectl " + String.join(" ", args) + " failed");
        }
    }

    static String kubectlOutput(String... args) {
        Process process = start(kubectlCommand(args), false);
        try {
            String out = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
            if (waitFor(process) != 0) {
                throw new IllegalStateException("kubectl " + String.join(" ", args) + " failed: " + out);
            }
            return out;
        } catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Applies an environment (infra/k8s/local or local-naive) and waits until every Deployment finished rolling. */
    static void applyAndWait(String environment) {
        kubectl("apply", "-k", "infra/k8s/" + environment);
        for (String deployment : DEPLOYMENTS) {
            kubectl("rollout", "status", "deployment/" + deployment, "--timeout=300s");
        }
    }

    /** Name of one running pod of a Deployment. */
    static String onePod(String deployment) {
        return kubectlOutput("get", "pods", "-l", "app.kubernetes.io/name=" + deployment,
                "--field-selector=status.phase=Running", "-o", "jsonpath={.items[0].metadata.name}");
    }

    /**
     * Kills the pod's JVM with SIGKILL, as a crash or an out-of-memory kill would: no shutdown hook,
     * no graceful shutdown, no preStop, nothing flushed. The kubelet sees the container exit (code
     * 137), marks the pod not ready at once (so the Service stops sending it requests) and restarts
     * the container. Done from the k3d node (a Docker container), where the container's process is
     * visible: a process inside the container cannot SIGKILL its own PID 1.
     *
     * @return the container's restart count before the kill, for {@link #awaitRestartedAndReady}
     */
    static int crashContainer(String pod) {
        int restarts = Integer.parseInt(kubectlOutput("get", "pod", pod, "-o",
                "jsonpath={.status.containerStatuses[0].restartCount}"));
        String containerId = kubectlOutput("get", "pod", pod, "-o",
                "jsonpath={.status.containerStatuses[0].containerID}").replace("containerd://", "");
        String node = kubectlOutput("get", "pod", pod, "-o", "jsonpath={.spec.nodeName}");
        Process process = start(List.of("docker", "exec", node, "sh", "-c",
                "kill -9 $(crictl inspect -o go-template --template '{{.info.pid}}' " + containerId + ")"), true);
        if (waitFor(process) != 0) {
            throw new IllegalStateException("could not kill the JVM of " + pod);
        }
        return restarts;
    }

    /** Waits until Kubernetes has restarted the pod's container and the new JVM passes its readiness probe. */
    static void awaitRestartedAndReady(String pod, int restartsBefore, Duration maxWait) {
        long deadline = System.nanoTime() + maxWait.toNanos();
        while (System.nanoTime() < deadline) {
            String[] state = kubectlOutput("get", "pod", pod, "-o",
                    "jsonpath={.status.containerStatuses[0].restartCount},{.status.containerStatuses[0].ready}").split(",");
            if (Integer.parseInt(state[0]) > restartsBefore && Boolean.parseBoolean(state[1])) {
                return;
            }
            sleep(Duration.ofSeconds(1));
        }
        throw new IllegalStateException(pod + " was not restarted and ready within " + maxWait);
    }

    private static List<String> kubectlCommand(String... args) {
        List<String> command = new ArrayList<>(List.of("kubectl", "--context", CONTEXT, "-n", NAMESPACE));
        command.addAll(List.of(args));
        return command;
    }

    // ---- the k6 run ----------------------------------------------------------------------

    /** One k6 run of loadtest/k8s-traffic.js, with the lines it logs collected as they arrive. */
    static final class TrafficRun {
        private final Process process;
        private final CountDownLatch started = new CountDownLatch(1);
        private volatile long startNanos;
        private volatile String slotId;
        /** reservation id -> username of its owner (through the gateway only the owner may read it). */
        final Map<String, String> accepted = new ConcurrentHashMap<>();
        /** second since traffic start -> failed requests started in that second, per kind. */
        final Map<Integer, AtomicInteger> failedReserve = new ConcurrentHashMap<>();
        final Map<Integer, AtomicInteger> failedRead = new ConcurrentHashMap<>();
        final Map<String, AtomicInteger> failedByStatus = new ConcurrentHashMap<>();
        final AtomicInteger retryOk = new AtomicInteger();
        final AtomicInteger failedAfterRetry = new AtomicInteger();
        final List<String> events = new CopyOnWriteArrayList<>();
        final int durationSeconds;

        private TrafficRun(Process process, int durationSeconds) {
            this.process = process;
            this.durationSeconds = durationSeconds;
            Thread reader = new Thread(this::readLines, "k6-output");
            reader.setDaemon(true);
            reader.start();
        }

        static TrafficRun start(String name, String mode, int durationSeconds, int rate, boolean retry) {
            List<String> command = List.of("k6", "run", "--quiet", "--log-format", "raw",
                    "-e", "NAME=" + name, "-e", "MODE=" + mode, "-e", "DURATION_S=" + durationSeconds,
                    "-e", "RATE=" + rate, "-e", "RETRY=" + (retry ? "1" : "0"), "loadtest/k8s-traffic.js");
            TrafficRun run = new TrafficRun(K8sDemoSupport.start(command, false), durationSeconds);
            try {
                long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(3);
                while (!run.started.await(1, TimeUnit.SECONDS)) {
                    if (!run.process.isAlive()) {
                        throw new IllegalStateException("k6 exited (code " + run.process.exitValue()
                                + ") before sending traffic; its error is printed above");
                    }
                    if (System.nanoTime() > deadline) {
                        throw new IllegalStateException("k6 did not start sending traffic within 3 minutes");
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            return run;
        }

        private void readLines() {
            try (BufferedReader lines = new BufferedReader(
                    new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = lines.readLine()) != null) {
                    handle(line);
                }
            } catch (java.io.IOException e) {
                // k6 exited; awaitExit() reports its exit code.
            }
        }

        private void handle(String line) {
            String[] part = line.trim().split(" ");
            switch (part[0]) {
                case "SLOT" -> {
                    slotId = part[1];
                    startNanos = System.nanoTime();
                    started.countDown();
                }
                case "ACCEPTED" -> accepted.put(part[1], part[2]);
                case "FAILED" -> {
                    int second = Integer.parseInt(part[1]);
                    (part[2].equals("read") ? failedRead : failedReserve)
                            .computeIfAbsent(second, s -> new AtomicInteger()).incrementAndGet();
                    failedByStatus.computeIfAbsent(part[3].equals("0") ? "no answer" : "HTTP " + part[3],
                            s -> new AtomicInteger()).incrementAndGet();
                }
                case "RETRY_OK" -> retryOk.incrementAndGet();
                case "FAILED_AFTER_RETRY" -> failedAfterRetry.incrementAndGet();
                default -> {
                    // k6's own warning for each request without an answer; already counted via FAILED.
                    if (!line.startsWith("Request Failed")) {
                        System.out.println(line); // k6's own output: the summary table, errors
                    }
                }
            }
        }

        String slotId() {
            return slotId;
        }

        int secondsSinceStart() {
            return (int) TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - startNanos);
        }

        void sleepUntilSecond(int second) {
            long wakeAt = startNanos + TimeUnit.SECONDS.toNanos(second);
            long millis = TimeUnit.NANOSECONDS.toMillis(wakeAt - System.nanoTime());
            if (millis > 0) {
                sleep(Duration.ofMillis(millis));
            }
        }

        /** Notes what happened at the current second; printed in the timeline. */
        void event(String what) {
            String entry = "t=" + secondsSinceStart() + "s " + what;
            events.add(entry);
            System.out.println(">>> " + entry);
        }

        int awaitExit() {
            return waitFor(process);
        }

        int totalFailedReserve() {
            return failedReserve.values().stream().mapToInt(AtomicInteger::get).sum();
        }

        int totalFailedRead() {
            return failedRead.values().stream().mapToInt(AtomicInteger::get).sum();
        }

        /** Failed requests per 5-second window, only the windows that had any. */
        void printFailureTimeline() {
            Map<Integer, int[]> windows = new TreeMap<>();
            failedReserve.forEach((s, n) -> windows.computeIfAbsent(s / 5 * 5, w -> new int[2])[0] += n.get());
            failedRead.forEach((s, n) -> windows.computeIfAbsent(s / 5 * 5, w -> new int[2])[1] += n.get());
            System.out.println("Kubernetes actions:");
            events.forEach(e -> System.out.println("  " + e));
            if (windows.isEmpty()) {
                System.out.println("Failed requests per 5 s window: none in the whole run.");
                return;
            }
            System.out.println("Failed requests per 5 s window (only windows with failures):");
            System.out.printf("  %-10s %12s %12s%n", "window", "POST failed", "GET failed");
            windows.forEach((w, n) -> System.out.printf("  %-10s %12d %12d%n", w + "-" + (w + 5) + " s", n[0], n[1]));
            System.out.println("  by cause: " + new TreeMap<>(failedByStatus));
        }
    }

    // ---- following the sagas -------------------------------------------------------------

    /** Final picture after the traffic: reservation statuses and the slot's seat counts. */
    record Outcome(Map<String, Integer> statuses, int notFinished, int capacity, int available, int activeHolds) {

        int count(String status) {
            return statuses.getOrDefault(status, 0);
        }

        boolean invariantHolds() {
            return available + activeHolds == capacity;
        }
    }

    /**
     * Polls GET /reservations/{id} through the gateway for every accepted reservation until all
     * have a final status or the time is up, then reads the slot.
     */
    static Outcome followToTheEnd(Map<String, String> ownerById, String slotId, Duration maxWait) throws Exception {
        Map<String, String> tokens = new ConcurrentHashMap<>();
        for (String user : Set.copyOf(ownerById.values())) {
            tokens.put(user, login(user));
        }
        Map<String, String> last = new ConcurrentHashMap<>();
        List<String> moving = new ArrayList<>(ownerById.keySet());
        long deadline = System.nanoTime() + maxWait.toNanos();
        try (ExecutorService pool = Executors.newFixedThreadPool(8)) {
            while (!moving.isEmpty() && System.nanoTime() < deadline) {
                List<String> still = new CopyOnWriteArrayList<>();
                List<java.util.concurrent.Future<?>> calls = new ArrayList<>();
                for (String id : moving) {
                    calls.add(pool.submit(() -> {
                        String status = getJson("/reservations/" + id, tokens.get(ownerById.get(id)))
                                .get("status").asString();
                        last.put(id, status);
                        if (!FINAL_STATUSES.contains(status)) {
                            still.add(id);
                        }
                        return null;
                    }));
                }
                for (java.util.concurrent.Future<?> call : calls) {
                    call.get();
                }
                moving = new ArrayList<>(still);
                if (!moving.isEmpty()) {
                    sleep(Duration.ofSeconds(1));
                }
            }
        }
        Map<String, Integer> statuses = new TreeMap<>();
        last.values().forEach(s -> statuses.merge(s, 1, Integer::sum));
        JsonNode slot = getJson("/slots/" + slotId, login("alice"));
        return new Outcome(statuses, moving.size(), slot.get("capacity").asInt(), slot.get("available").asInt(),
                slot.get("activeHolds").asInt());
    }

    /** The demo accounts' passwords follow one pattern: alice / alice-demo-password. */
    private static String login(String user) throws Exception {
        HttpResponse<String> response = HTTP.send(HttpRequest.newBuilder(URI.create(GATEWAY + "/auth/login"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(
                        "{\"username\":\"" + user + "\",\"password\":\"" + user + "-demo-password\"}"))
                .timeout(Duration.ofSeconds(10)).build(), HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new IllegalStateException("login: HTTP " + response.statusCode());
        }
        return JSON.readTree(response.body()).get("accessToken").asString();
    }

    private static JsonNode getJson(String path, String token) throws Exception {
        HttpResponse<String> response = HTTP.send(HttpRequest.newBuilder(URI.create(GATEWAY + path))
                .header("Authorization", "Bearer " + token).timeout(Duration.ofSeconds(10)).build(),
                HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new IllegalStateException("GET " + path + ": HTTP " + response.statusCode());
        }
        return JSON.readTree(response.body());
    }

    // ---- processes -----------------------------------------------------------------------

    private static Process start(List<String> command, boolean inheritOutput) {
        ProcessBuilder builder = new ProcessBuilder(command).directory(ROOT.toFile()).redirectErrorStream(true);
        if (inheritOutput) {
            builder.redirectOutput(ProcessBuilder.Redirect.INHERIT);
        }
        try {
            return builder.start();
        } catch (java.io.IOException e) {
            throw new IllegalStateException("cannot start " + command.getFirst() + " (is it installed and on PATH?)", e);
        }
    }

    private static int waitFor(Process process) {
        try {
            return process.waitFor();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    static void sleep(Duration duration) {
        try {
            Thread.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}

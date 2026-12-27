# Phase 7 notes: Kubernetes (k3d) and the AWS subset

## What was built

1. One multi-stage Dockerfile for all 5 services: Maven runs inside Docker, and the image keeps only an Alpine JRE plus the jar, running as uid 10001. CI builds all 5 images and checks the user.
2. `infra/k8s/`: Kustomize manifests. Each service has a Deployment (probes on actuator health groups, resource limits, rolling-update settings, preStop pause, non-root, read-only root filesystem). ConfigMaps and Secrets are generated per environment (`local`, `local-naive`, `aws`).
3. `make k3d-up`: a one-node k3d cluster on the docker-compose network. The 5 services run in Kubernetes; Postgres, Redpanda, Redis and Grafana stay in compose (ADR 0010).
4. Two demos under k6 load: `make demo-rolling-update` (naive vs fixed manifests) and `make demo-pod-kill` (SIGKILL to two JVMs mid-saga).
5. The AWS subset: `infra/k8s/aws` (gateway + reservation + one Postgres + Redis, sized for 1 GiB, tested on k3d) and `infra/aws/` scripts to launch, deploy and tear down one EC2 instance (**not run**). `docs/deployment.md` says exactly what ran where.

```mermaid
flowchart LR
    K6[k6 on the laptop] -->|localhost:8080| LB[k3d load balancer]
    subgraph k3d["k3d cluster (k3s in a Docker container)"]
        LB --> GS[Service gateway<br/>LoadBalancer]
        GS --> G1[gateway pod] & G2[gateway pod]
        G1 & G2 --> IS[Service inventory-service] & RS[Service reservation-service]
        IS --> I1[inventory pod] & I2[inventory pod]
        RS --> R1[reservation pod] & R2[reservation pod]
        P[payment pod]
        N[notification pod]
    end
    subgraph compose["docker-compose, same Docker network"]
        PG[(4 x Postgres)]
        RP{{Redpanda}}
        RD[(Redis)]
        L[Grafana LGTM]
    end
    I1 & I2 & R1 & R2 & P & N --> PG
    I1 & R1 & P & N <--> RP
    G1 & R1 --> RD
```

## The Kubernetes words, tied to this project

- **Container image**: a frozen file system plus a start command. Here: `reservation-platform/reservation-service:dev`, an Alpine JRE plus one jar.
- **Pod**: the smallest thing Kubernetes runs; here, one container (one JVM) with its own IP. Pods are cattle, not pets: when one dies, Kubernetes makes a new one with a new name and IP. Never point at a pod; point at a Service.
- **Deployment**: "keep N identical pods of this template running." `reservation-service` asks for 2. If a pod dies, the Deployment's controller starts another. Change the template (new image, new setting) and it replaces the pods gradually: a **rolling update**.
- **Service**: a stable name and virtual IP in front of a changing set of pods, chosen by label. The gateway calls `http://reservation-service:8082`, and Kubernetes spreads the connections over the pods that are **ready** right now. The Service names match the compose container names, so no config changed.
- **ConfigMap / Secret**: key-value settings injected as environment variables (`SPRING_DATASOURCE_URL`, the database password). A Secret is only base64, not encrypted; ours hold dev values, like compose.
- **Probes**: the kubelet (the agent on each node) calls three HTTP endpoints:
  - **startup** `/actuator/health/liveness`: "has it finished booting?" It gives Spring up to 2 minutes; the other two probes wait for it.
  - **liveness** `/actuator/health/liveness`: "is the JVM stuck?" 3 failures in a row = **restart the container**. Only the app's own state counts, never the database.
  - **readiness** `/actuator/health/readiness`: "may it get traffic?" Failing = **removed from the Service**, not restarted. Includes the service's database.
- **Rolling update**: replace pods a few at a time. `maxSurge: 1` = start one extra new pod; `maxUnavailable: 0` = never remove an old pod until a new one is ready.
- **preStop + graceful shutdown**: when a pod is deleted, Kubernetes removes it from the Service and sends SIGTERM *at the same time*. The `preStop` sleep (10 s) lets the endpoint change reach every node before Spring stops accepting requests. Then `server.shutdown: graceful` lets in-flight requests finish (up to 20 s).

## Results (real runs, `docs/results/results.md`, Phase 7 section)

| | Naive (no probes, no preStop) | Fixed |
|---|---|---|
| Rolling update of gateway + inventory + reservation under 20 POST/s + 10 GET/s: failed requests | 300 of 4,501 (6.7%) | 1 of 18,007 over 4 runs (one HTTP 500 in run 1, then 0, 0, 0) |
| Kubernetes said "rolled out" after | 2 to 4 s (lie: no JVM was listening yet) | 17 to 30 s |
| SIGKILL to a reservation JVM and the payment JVM under load, 2 runs | n/a | no request failed at a kill; 3,603 of 3,603 reservations CONFIRMED (run 2 had 13 timeouts before the kills, after a cluster restart, cause not found) |

## Why each non-obvious decision, and what breaks without it

**Readiness includes the database, liveness does not** (`management.endpoint.health.group.*` in
each `application.yml`). If Postgres goes down, readiness turns 503 and the pod stops getting
requests it could not serve. If liveness included the database, every pod would fail liveness
together and Kubernetes would restart all of them in a loop. A restart cannot fix the database, and
the restarts add cold starts on top of the outage. `HealthProbesTest` (payment-service) stops a
real Postgres and checks: readiness 503, liveness 200.

**A startup probe, separately.** Without it, liveness would have to allow for the slowest boot
(Flyway, a cold JVM). Then a JVM stuck later would also take that long to be noticed, or else a
slow boot would be killed before it finished.

**`maxUnavailable: 0`, `maxSurge: 1`.** An old pod goes away only after a new one is ready.
The default (25% each) gives the same with 2 replicas, but written out it is a decision, not luck.

**The 10 s preStop sleep.** Removing a pod from the Service and stopping it happen at the same
time, and the removal takes a moment to reach every node's routing rules. Without the pause, the
pod stops accepting while requests are still routed to it: connection refused. With
`terminationGracePeriodSeconds: 45` > 10 s preStop + 20 s graceful shutdown.

**The naive demo shows what the probes are for.** Without a readiness probe a pod counts as
ready when its process starts, about 10 s before Spring listens. Kubernetes reported the rollout
done in 2 to 4 s, and 300 requests went to JVMs that were not listening yet.

**Memory request = limit, CPU limit 2.** Memory cannot be throttled, only killed (OOMKilled), so
reserve what the pod may use; the 512 MB matches compose. The JVM sizes its garbage collector and
thread pools from the CPU *limit*, so a limit of 1 would make it act like a 1-core machine and boot
slowly.

**Kustomize generators add a hash to ConfigMap names.** Changing a value creates
`platform-config-<new hash>`, which changes the Deployment, which rolls the pods. A ConfigMap
edited in place is invisible to running pods until they happen to restart.

**Datastores stay in compose; the cluster joins the compose network** (ADR 0010). It means one
definition of each datastore, and pods use the same internal names compose containers use. The
cost: run `make k3d-down` before `make down`. On the very first run, pods started before the
cluster's DNS (CoreDNS) was ready and crashed 3 times; `k3d-up` now waits for CoreDNS.

**The pod-kill demo uses SIGKILL, not `kubectl delete`.** A deleted pod is taken out of the
Service and still gets SIGTERM, so it leaves politely. `kill -9` on the JVM, sent from the k3d
node, is a real crash (exit code 137, like OOMKilled). The kubelet then marks the pod not ready
right away and restarts the container. Requests failed only if they were inside the JVM at that
instant, which at 15 ms each was none in either run. The sagas finished because every step's next
event was already in the outbox or in Kafka (Phase 2).

**Two replicas of reservation-service are safe** because the outbox publisher and the
compensation poller take rows with `FOR UPDATE SKIP LOCKED` (each row goes to one pod), and
consumers are idempotent (`processed_message`).

**The image is built inside Docker.** Before, `make up` copied a jar built on the host. Now the
image builds anywhere Docker runs (CI, the AWS script) with no host JDK. `MODULE` is declared
only in the last stage, so Docker builds the Maven stage once and reuses it for all 5 images. A
cache mount keeps `~/.m2` between builds. The first build takes about 4 minutes (dependency
downloads).

**The AWS subset switches Kafka off rather than pointing it nowhere.** First try: with no broker,
the Kafka clients retried thousands of times a second (35,962 log lines in a pod's first 33 s,
up to half a CPU core). Now listeners do not start, topics are not created, the outbox schedule
is off, and the admin client backs off. On that box a reservation stays PENDING with its outbox
row waiting, which is exactly what the outbox promises.

## Known limits (honest list)

- AWS: **NOT RUN**. The manifests ran on k3d; the EC2 scripts have only been syntax-checked.
- One HTTP 500 in 18,007 requests during fixed rolling updates; its cause was not captured (see results.md).
- 13 request timeouts in the second pod-kill run, before the kills, right after a cluster restart; they never reached a gateway JVM (no trace). Cause not found.
- One node: nothing here spreads pods over machines (no anti-affinity, no PodDisruptionBudget); losing the node loses everything.
- Dev Secrets in the repo for k3d (as in compose). No NetworkPolicies. No Ingress/TLS: the gateway is a plain LoadBalancer Service on 8080.
- The `:dev` tag is reused, so a new image needs `make k3d-redeploy` (rollout restart). Real setups use a unique tag per build (for example the git SHA).
- Run `make test` with the cluster and compose stopped (`k3d cluster stop reservation-platform`, `docker compose -f infra/docker-compose.yml stop`). With both running (about 6 GB of the 7.6 GB Docker has here), `make test` failed twice: `CapacityInvariantTest` timed out at 90 s, and once a Redis call took over 500 ms. With both stopped: 133 of 133, twice in a row.

## Commands

```bash
make k3d-up                # images, datastores (compose), cluster, deploy, wait (first time: a few minutes)
make k3d-status            # deployments and pods: READY, RESTARTS, IPs
make demo-rolling-update   # naive then fixed, about 8 minutes; leaves the fixed manifests applied
make demo-pod-kill         # about 3 minutes
make k3d-redeploy          # after a code change
make k3d-down              # delete the cluster (BEFORE make down)
make down                  # stop compose and delete its data
```

Reading `demo-rolling-update`:
- The `>>>` lines are the timeline: when the restart was issued and when each rollout finished.
- "Failed requests per 5 s window" shows when failures happened. In naive mode they fall between
  the restart and about 15 s later; "no answer" means connection refused.
- The last lines follow every accepted reservation to its final status and check
  `available + activeHolds == capacity`.

Reading `demo-pod-kill`: the timeline shows each SIGKILL and when that container was restarted and ready. Then
"Failed requests" and the retry line (POSTs retried with the same Idempotency-Key), then the
statuses: every accepted reservation should be CONFIRMED.

Look around by hand:

```bash
kubectl --context k3d-reservation-platform -n reservation-platform get pods -w
kubectl --context k3d-reservation-platform -n reservation-platform describe pod <name>   # probes, events
kubectl --context k3d-reservation-platform -n reservation-platform logs deploy/reservation-service
kubectl --context k3d-reservation-platform -n reservation-platform get endpoints reservation-service  # ready pod IPs
```

AWS (costs money; read `infra/aws/README.md` first): `launch.sh`, `deploy.sh`, then always `teardown.sh`.

## Interview questions

**1. What is the difference between a liveness and a readiness probe, and which one checks your database?**
Readiness decides whether a pod gets traffic; failing it removes the pod from the Service. Liveness
decides whether the container is restarted. Only readiness checks the database: a database outage
should stop traffic, not restart every pod in a loop. `HealthProbesTest` proves it against a real
Postgres.

**2. How do you get a rolling update with no failed requests?**
A readiness probe, so a new pod gets traffic only when it can serve. `maxUnavailable: 0`, so an old
pod leaves only after a new one is ready. A preStop pause, so a stopping pod keeps serving while
the endpoint removal spreads. Graceful shutdown, so in-flight requests finish. Measured: without
them 6.7% of requests failed; with them, 1 in 18,007 over 4 runs.

**3. A pod running the saga orchestrator crashes mid-request. What is lost?**
Nothing that was committed. Each step writes its next event to the outbox in the same transaction,
so committed work is in Postgres and the other replica's publisher (or the restarted pod) sends
it. Kafka redelivers anything a consumer had not committed, and the inbox drops duplicates. A
request that was inside the JVM gets no answer; the client retries with the same Idempotency-Key.
Demo: 2 JVMs killed under load, twice: 3,603 of 3,603 reservations confirmed.

**4. Why didn't you put Postgres and Kafka into the cluster?**
For a local demo it duplicates what compose already defines and teaches nothing about the
failure modes. The cluster joins the compose network and uses the same names. In production they
would be managed services anyway; the services only read a URL from a ConfigMap, so the manifests
would not change (ADR 0010).

**5. What exactly runs on AWS?**
As of this phase, nothing has been run there. I wrote and tested (on k3d) a two-service subset,
gateway and reservation plus their Postgres and Redis, for one free-tier EC2 instance with k3s.
The full system does not fit in 1 GiB: the 5 services alone measured about 1.5 GiB. No EKS, no
autoscaling, no managed Kafka.

# 05: Resume and honesty rules

## Safe to claim ONLY after you actually did it

| Claim | Condition |
|---|---|
| "Kafka-compatible (Redpanda)" | You ran it. Never write "Kafka in production". |
| "Redis" | Used for the five jobs, tested with Redis killed. |
| "Docker, GitHub Actions, Testcontainers, k6" | In the repo and green. |
| "Kubernetes (k3d, local)" | Only after Phase 7. Say local. |
| "AWS EC2 + k3s (2-service subset)" | Only if you really deployed it and tore it down. Never write EKS, ECS or "cloud-native on AWS" for this. |
| Any number | Only if it is in `docs/results/results.md` from a real run. |

## Template bullets (fill with YOUR measured numbers)

- Built a 5-service reservation and payment platform (Spring Boot, PostgreSQL per service, Redpanda/Kafka-compatible, Redis) to reproduce and fix 10 distributed-systems failure modes, each with an automated test and a k6 before/after measurement.
- Eliminated lost events and duplicate effects with a transactional outbox, idempotent consumers and API idempotency keys; verified **<N> lost events and <N> duplicate charges across <N> chaos-run reservations**.
- Fixed overselling of the last slot with a single conditional UPDATE (**<N> oversold under <N> concurrent requests**, down from <N> naive); showed why a Redis distributed lock is insufficient.
- Implemented an orchestrated saga with compensation, retries and a DLQ replay tool; capacity invariant held under **<N>% injected payment failures**.
- Cut cascading failure with Resilience4j timeouts, circuit breaker and bulkhead (**p99 <A> ms to <B> ms**, error rate <X>% to <Y>% under injected 5 s dependency latency).
- Traced requests across HTTP and Kafka hops with OpenTelemetry and Grafana.

Keep the resume to 2 or 3 of these. Put the full list in the repo README.

## Interview integrity rules

- Say "personal project" every time. Never imply production use.
- Open with the honesty line: "I'd run this domain as a modular monolith; I built this to study distributed failure."
- If you don't know something about the code Claude wrote, say "let me think through what the code does", then reason from the patterns in `docs/02-why.md`. Do not bluff.
- Know your own limitations section cold.

## What to do with BotLeague

BotLeague is your real production-style project. This one supports it: same discipline (load-test, find the root cause, measure the fix), applied to distributed boundaries. Lead with BotLeague, then say "to go deeper on distributed systems I built a second project".

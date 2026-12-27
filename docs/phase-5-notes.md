# Phase 5 notes: resilience and dead letters (failure modes 7 and 8)

## What was built

1. Every Kafka consumer (inventory, payment, reservation) now sends a failing record to `<topic>.retry`, tries it again after 1 s, 2 s and 4 s, then parks it on `<topic>.dlq` with its error and attempt count. The consumer never stops. The naive "retry forever" is behind `demo.naive.poison-message`.
2. A replay tool (`make replay-dlq`) republishes chosen DLQ records after a fix, with a dry-run flag.
3. reservation-service asks inventory over HTTP whether a slot still has seats before accepting a request (sold out = 409 at once).
4. That call is guarded by a 500 ms timeout, a circuit breaker and a bulkhead (Resilience4j). If it fails, the request is still accepted and the async hold decides (ADR 0008). No guards: `demo.naive.cascading-failure`.
5. A chaos switch makes inventory 5 s slower at runtime; metrics show breaker state, fallbacks, retries and DLQ depth.

Words used below:
- **Poison message**: a message that makes its consumer fail every time it is handled.
- **Partition**: Kafka splits a topic into partitions, and delivers each partition strictly in order. One stuck record stops everything behind it in its partition.
- **DLQ (dead-letter queue)**: a topic where messages that could not be handled are kept for a human, unchanged.
- **Replay**: sending a parked message back to its original topic after the cause was fixed.
- **Cascading failure**: one slow or broken service makes its callers slow or broken too, and their callers, until "everything is down".
- **Fallback**: what the code does instead when a call fails or is not attempted.

```mermaid
flowchart LR
    T[reservation.events] --> C{inventory consumer}
    C -- ok --> DB[(Postgres: hold + inbox + outbox)]
    C -- throws --> R[reservation.events.retry<br/>attempts, not-before]
    R -- "after 1 s / 2 s / 4 s" --> C2{same handler}
    C2 -- ok --> DB
    C2 -- "throws, 4th try" --> D[reservation.events.dlq<br/>payload + error + attempts]
    C -- "cannot parse" --> D
    D -- "make replay-dlq (after the fix)" --> T
```

```mermaid
sequenceDiagram
    participant G as gateway
    participant R as reservation
    participant I as inventory
    G->>R: POST /reservations
    R->>R: bulkhead: fewer than 20 calls in flight? (else fallback)
    R->>R: circuit breaker CLOSED? (OPEN = fallback, no call)
    R->>I: GET /slots/{id}/availability (timeout 500 ms)
    alt answered: seats left
        I-->>R: available > 0
        R-->>G: 202, saga starts
    else answered: sold out
        I-->>R: available = 0
        R-->>G: 409
    else slow, down, or breaker open
        R-->>G: 202 anyway (fallback): inventory's async hold decides
    end
```

## Results (real runs, details in `docs/results/results.md`)

| `make demo-poison-message`, 100 good + 1 poison on one partition | Naive | Fixed |
|---|---|---|
| good events behind the poison handled within 20 s | 0 of 50 | 50 of 50 |
| poison | retried every second, forever | parked after 4 tries (11.1 s) |
| after the fix | all handled 0.6 s after the cure | replayed: handled 0.5 s later |

| `make demo-cascading-failure`, inventory +5 s for 30 s, through the gateway | Naive | Fixed |
|---|---|---|
| POST /reservations: slower than 2 s / p50 / p99 | 94.3% / 5526 ms / 7484 ms | 0% / 8 ms / 511 ms |
| GET /slots/{id} (never calls reservation): slower than 2 s / p99 | 12.9% / 2609 ms | 0% / 17 ms |
| failed (no 202/200 within 10 s) | 0% | 0% |
| circuit breaker | none | OPEN 1 s after the slowdown, CLOSED 4 s after the fix |

## Timeout, circuit breaker, bulkhead, retry: what each one is, with this repo's example

| | What it does | What it does NOT do | Example in this repo |
|---|---|---|---|
| **Timeout** | Limits how long ONE call may take. After that, give up and free the thread. | It does not stop you calling a sick service again and again: every call still pays the full 500 ms. | reservation's HTTP client to inventory gives up after 500 ms (`AvailabilityConfig.restClient`). Measured p99 during the slowdown: 511 ms. |
| **Circuit breaker** | Watches the recent calls. When too many fail, it stops calling for a while (OPEN) and answers with the fallback at once. Then it lets a few trial calls through (HALF_OPEN) to see if the service recovered. | It does not limit how many calls run at the same moment. Before it opens, 20 slow calls could still be in flight. | The `inventory` breaker: last 20 calls, at least 10, opens at 50% failures, stays open 5 s, then 3 trial calls. In the demo it opened at 16 s and closed at 49 s. |
| **Bulkhead** | Limits how many calls to one dependency run at the same time. The rest get the fallback instead of waiting. Named after the walls that stop one leak from sinking a whole ship. | It does not make a call faster or decide that a service is sick. | At most 20 concurrent availability calls, out of reservation's 200 request threads. `SlotAvailabilityTest`: 40 parallel calls, never more than 20 reach inventory. In the demo, 17 calls got `bulkhead_full`. |
| **Retry** | Tries a failed operation again, usually after a growing wait (backoff), because many failures are short (a restart, a lock, a network blip). | It does not help with a permanent failure. Retrying a slow service immediately even adds load. Never retry without a limit. | Kafka consumers: 3 retries after 1 s, 2 s, 4 s via `<topic>.retry`, then the DLQ. The saga's compensation retrier (Phase 3) is another one. The HTTP pre-check is deliberately NOT retried: its fallback is to accept. |

How they work together on the availability call: the bulkhead caps how many calls can wait, the
timeout caps how long each waits, the breaker stops the calls entirely while inventory is sick,
and the fallback decides what the user gets meanwhile.

## Why each non-obvious decision, and what breaks without it

- **Fallback = accept the reservation, not 503.** The availability answer is only a hint; the
  conditional UPDATE in inventory decides (Phase 1). Refusing when the hint is missing would
  turn an inventory slowdown into refused bookings. Accepting costs nothing in correctness: a
  full slot still ends `REJECTED_NO_SLOT`, asynchronously. (ADR 0008 says when 503 is right.)
- **Bulkhead outside the breaker, timeout inside.** The bulkhead decides first whether there is
  room, then the breaker decides whether to call at all, then the timeout bounds the call.
  Bulkhead rejections are not counted as inventory failures, so a burst of our own traffic does
  not open the breaker.
- **Bulkhead with zero waiting.** A bulkhead that queues callers is just a slower way to run out
  of threads.
- **404 is not a failure for the breaker.** An unknown slot is a normal answer. Counting it would
  let a client open our breaker by asking for made-up slot ids.
- **The pre-check runs inside the idempotency guard.** A retried request with the same key gets
  its stored answer and never asks inventory. Otherwise a client's retries during an inventory
  slowdown would add load exactly when it hurts.
- **Failed records leave the partition at once (to `.retry`).** Retrying in place, even with a
  limit, blocks the partition for the whole backoff: 7 s per poison message with our delays, and
  every good record behind it waits.
- **The copy to `.retry`/`.dlq` is sent before the offset is committed, and the send is
  synchronous.** If Kafka refuses it, Spring delivers the record again. Without that, a failed
  record could vanish between the two topics.
- **Unparseable messages skip the retries.** Bytes that are not an event will not become one in
  4 seconds. Retrying only delays the DLQ entry.
- **One retry topic per source topic, shared by groups, with an `x-failed-group` header.** Both
  inventory and payment read `reservation.events`. Without the header, payment would also
  retry inventory's failures (harmless thanks to the inbox, but confusing in logs and metrics).
- **Replay goes to the original topic, so every group sees the event again.** Safe because every
  consumer has an inbox: groups that handled it already skip it. Without the inbox, replay would
  double-book.
- **The replay tool refuses to run without a selection, and has `--dry-run`.** A typo should not
  replay a whole DLQ.
- **Spring Kafka's default handler dropped records with only a log line.** Before this phase, a
  record that failed 10 times in a row (no backoff) was logged and skipped. The message itself
  was gone; only a log line was left behind.

## Known limits (honest list)

- **A retried record can overtake later records with the same key.** That gives up ordering for
  that one record. It is safe here because the orchestrator waits for a reply before its next
  command, and the state machine ignores events that come out of order (ADR 0008).
- **The retry listener sleeps out the backoff.** Other records on that retry partition wait up to
  4 s. Spring's built-in retry topics use one topic per delay to avoid this.
- **The DLQ is never trimmed.** `messaging.dlq.depth` counts every record ever parked; alert on a
  change, not on the value.
- **While the breaker is open, there is no instant 409 for sold-out slots.** Those requests end
  `REJECTED_NO_SLOT` a moment later instead.
- **No timeout was set on the gateway's routes to the services.** Phase 5 guards the call that
  actually goes slow (reservation to inventory). A route timeout at the gateway would be the next
  layer of defence; it is not built.

## Commands

```
make test                       # includes PoisonMessageTest, NaivePoisonMessageTest, SlotAvailabilityTest
make demo-poison-message        # Testcontainers, no stack needed: naive, then fixed
make demo-cascading-failure     # builds, starts the stack, k6 naive then fixed (about 6 minutes)
make replay-dlq DLQ=reservation.events.dlq ARGS="--group inventory-service --dry-run"
```

How to read `make demo-poison-message`:
- NAIVE: "handled behind the poison: 0 of 50" for 20 s is the stuck partition. The last line shows
  they were blocked, not lost.
- FIXED: "all 100 good events handled" comes first; the poison is parked about 7 s later (its 3
  retries), then replayed and handled.

How to read `make demo-cascading-failure`:
- The `t=..s` lines: when chaos switched on and off, and every breaker state change (fixed run).
- Table per run: compare the `during` rows. Naive: "Slow (>2 s)" around 94% for reservations, and
  slot reads slow too although they never call reservation: that is the spread. Fixed: all
  under 2 s; p99 near 500 ms (the timeout).
- Tables are also written to `loadtest/results/cascading-failure-naive.md` and `-fixed.md`.

How to read `make replay-dlq`: one line per DLQ record with its group, attempts, error and the
action ("would replay to ...", "replayed to ...", "skip (not selected)", or "skip (no
x-original-topic ...)" for a compensation parked by the saga in Phase 3). Drop `--dry-run` to send.

By hand, with the stack running (Git Bash):
```
curl -X PUT localhost:8081/internal/chaos/availability-latency -H 'Content-Type: application/json' -d '{"ms":5000}'
curl -s 'localhost:8082/actuator/metrics/resilience4j.circuitbreaker.state?tag=state:open'
curl -s localhost:8082/actuator/metrics/reservation.availability.fallback
curl -s 'localhost:8081/actuator/metrics/messaging.dlq.depth?tag=topic:reservation.events.dlq'
curl -X PUT localhost:8081/internal/chaos/availability-latency -H 'Content-Type: application/json' -d '{"ms":0}'
```

## Interview questions

1. **One message makes your consumer throw. What happens, step by step?**
   The error handler copies it to `reservation.events.retry` with `x-attempts=1` and a not-before
   time 1 s ahead, synchronously, then the offset is committed and the consumer takes the next
   record. The retry listener waits until the not-before time and runs the same handler. On
   failure it goes back to the retry topic with a longer wait (2 s, then 4 s). After the 4th
   failure it goes to `reservation.events.dlq` with the original payload, the error and the
   attempt count. Metrics `messaging.retry.scheduled` and `messaging.dlq.parked` count each step.

2. **Why not just retry in place a few times before the DLQ?**
   Kafka delivers a partition in order. While you retry in place, nothing behind that record is
   handled. With our backoff that is 7 s per poison message; with "forever" it is until a human
   ships a fix. Measured: 0 of 50 events behind the poison handled in 20 s.

3. **Timeout, circuit breaker, bulkhead: why do you need all three?**
   - A timeout alone still sends every request into the slow service, and each one waits the full
     500 ms.
   - A breaker alone still lets the first slow calls pile up before it opens, and only it decides
     when to try again.
   - A bulkhead alone limits the damage to 20 threads but keeps those 20 busy.
   Together, each call is short, the number of waiting calls is capped, and the calls stop while
   the service is sick. Measured: reservation p99 of 511 ms during a 5 s slowdown, and inventory
   got about 60 slow calls instead of 1500.

4. **Your fallback accepts the reservation without the check. Isn't that wrong?**
   No, because the check was never the decision. Inventory's conditional UPDATE decides when the
   event arrives, so a sold-out slot still ends `REJECTED_NO_SLOT`. Without the hint you only lose
   the instant 409. If the call were the decision itself, such as charging a card, the fallback
   would have to be "no": 503 with `Retry-After`.

5. **How do you replay a DLQ message safely, and what could go wrong?**
   Fix the cause first. Run the replay tool with `--dry-run` and a selection (event id or failed
   group), then without. It republishes to the original topic with the same key and payload. Every
   consumer group sees the event again, and that is safe only because every consumer dedupes on
   `eventId` (inbox). Risks:
   - Replaying before the fix parks the message again; harmless, but it adds a DLQ entry.
   - The replayed message can arrive after newer events for the same reservation. The state
     machine ignores transitions that are no longer legal.

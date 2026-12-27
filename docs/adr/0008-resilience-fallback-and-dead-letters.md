# ADR 0008: When inventory is slow, accept the reservation; when a message keeps failing, park it

- Status: Accepted
- Date: 2026-12-27
- Phase: 5 (failure modes 7 and 8)

## Context

Phase 5 adds two kinds of failure handling, and each needed a decision.

1. **A synchronous call.** Before accepting `POST /reservations`, reservation-service now asks
   inventory `GET /slots/{id}/availability` over HTTP. If the slot is sold out, the client gets a
   409 at once instead of a saga that ends in `REJECTED_NO_SLOT` a moment later. This is the one
   synchronous call between two services (`docs/01-architecture.md`). Measured
   (`make demo-cascading-failure`): without a timeout, a 5 s slowdown in inventory made 94% of
   reservations take over 2 s, and slowed unrelated slot reads too (p99 2.6 s instead of 17 ms).
2. **A message that always fails.** Spring Kafka's default error handler retries a failing record
   10 times in place and then skips it with a log line: the message is gone. A handler that retries in
   place forever (the naive demo) blocks the partition instead. Measured
   (`make demo-poison-message`): 50 events stuck behind one poison message for as long as it
   takes to deploy a fix.

## Decision

### 1. The availability call: timeout, circuit breaker, bulkhead, and accept on failure

Around the call, outermost first (Resilience4j core modules, no Spring wrapper):

| Guard | Setting | What it prevents |
|---|---|---|
| Bulkhead (semaphore) | 20 concurrent calls, no waiting | inventory holding more than 20 of reservation's 200 request threads |
| Circuit breaker | last 20 calls, at least 10, open at 50% failures, open for 5 s, 3 trial calls | calling a sick service again and again; gives it room to recover |
| Timeout (HTTP client) | 500 ms connect and read | one slow answer holding a thread for seconds |

**Fallback: accept the request (202), not 503.** The pre-check is only a hint. The real decision
is inventory's conditional `UPDATE ... WHERE available > 0` when the `ReservationRequested`
event arrives (ADR 0002). So skipping the hint costs nothing in correctness: a request for a
full slot still ends `REJECTED_NO_SLOT`, just asynchronously, as before Phase 5. With 503, an
inventory slowdown would turn into refused bookings, which is the outage we are trying to
avoid.

When would 503 with `Retry-After` be right? When the call is the decision itself and nothing
later corrects a wrong guess, for example charging a card. Then "no answer" must mean "no".

- A **404** from inventory (unknown slot) does not count as a failure for the breaker. It answers
  "unknown", and the saga answers `SLOT_NOT_FOUND` as before.
- The pre-check runs **inside** the idempotency guard: a retry of an accepted request gets the
  stored answer without asking inventory again.
- The timeout is set on the HTTP client. Resilience4j's TimeLimiter is not needed: it exists for
  code that has no timeout of its own.

### 2. Failing messages: retry topic with backoff, then DLQ; never block, never drop

For every consumer (inventory, payment, reservation), in `common/deadletter`:

- A record whose handler throws is **not** retried in place. It is copied to `<topic>.retry`,
  with its attempt count and a "not before" time, and the consumer moves on to the next record.
- A `.retry` listener waits until the not-before time, then runs the same handler.
  - Tries: 4 in total (the first delivery plus retries 1 s, 2 s and 4 s later).
  - After the last try the record goes to `<topic>.dlq`, with key and value unchanged, and these
    headers: original topic, failed consumer group, attempts, error class and message.
- A record that cannot be parsed goes to the DLQ at once: retrying cannot help it.
- The copy to `.retry` / `.dlq` is sent synchronously before the offset is committed. If Kafka
  refuses it, the record is redelivered: never lost.
- Several groups read `reservation.events`, so they share `reservation.events.retry`. Each
  record carries the failed group's name, and other groups skip it.
- **Replay** (`DlqReplayer`, `make replay-dlq`) republishes selected DLQ records to their
  original topic.
  - The tool:
    - asks for a selection;
    - has a dry-run flag;
    - strips the dead-letter headers, so the retry count starts again;
    - never changes the DLQ itself.
  - Republishing to the shared topic is safe because every consumer is idempotent (inbox): groups
    that already handled the event skip it.
- Phase 3's parked compensations (`reservation.events.dlq` records written by the saga, no
  original-topic header) are skipped by the replay tool. The saga has its own replay endpoint.

## Consequences

- Measured: with inventory 5 s slower, reservations kept an 8 ms median and a 511 ms p99, with no
  failed requests, and slot reads were unaffected. Details in `docs/results/results.md`.
- While the breaker is open, no pre-check runs. Some requests for a sold-out slot are accepted
  and rejected by the saga a moment later instead of getting an instant 409.
- **A retried record can overtake later records with the same key.** Moving a failed record to
  the retry topic gives up per-key ordering for that record. This is acceptable here: the
  orchestrator sends the next command for a reservation only after it hears back about the
  previous one, and the state machine ignores events that arrive out of order.
- A retry listener sleeps to wait out the backoff, which delays other records on that retry
  partition by up to a few seconds. Spring Kafka's built-in retry topics avoid this with one
  topic per delay. With 3 retries of at most 4 s, one topic is simpler to read and to explain.
- The DLQ is never trimmed by the replay tool. `messaging.dlq.depth` counts every record ever
  parked, so an alert should fire when it changes.

## Alternatives rejected

- **503 + Retry-After as the fallback.** Rejected for the reasons above.
- **No pre-check at all** (pure async). Simplest and fully correct, but the client learns that a
  slot is full only by polling. The demo also needs one real synchronous call to show the
  cascade, as `docs/03-failure-modes.md` describes.
- **Spring Kafka `@RetryableTopic`.** It works, but with exponential backoff it creates one topic
  per delay. That breaks the `<topic>.retry` naming in CLAUDE.md, and its retry and DLT
  consumers per group are hidden behind the annotation. Our version is about 200 lines in
  `common/deadletter`, and every step is visible.
- **Retry in place a few times, then DLQ** (`DefaultErrorHandler` with backoff and a recoverer).
  Bounded, but the partition is blocked during the backoff (7 s per poison record with our
  delays), and every good record behind it waits that long.

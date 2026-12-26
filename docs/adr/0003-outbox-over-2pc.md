# ADR 0003: Publish events through a transactional outbox, not 2PC

- Status: Accepted
- Date: 2026-12-26
- Phase: 2 (failure modes 1 and 3: dual write, duplicate delivery)

## Context

Creating a reservation changes two systems: a row in Postgres and an event in Kafka
(`ReservationRequested`, which tells inventory to hold a seat). Postgres and Kafka do not share
a transaction. The naive code commits the row and then sends the event. If the process dies
between those two lines, the reservation exists and the event never does. Nothing retries it,
so the reservation stays `PENDING` forever.

Measured (`make demo-dual-write`, `docs/results/results.md`): 100 reservations with a 30% crash
chance between commit and send lost 22 events.

CLAUDE.md rule 2 forbids "save to DB, then send to Kafka" in one method.

## Decision

1. **Outbox write.** The business row and an `outbox` row holding the full event envelope are
   inserted in ONE Postgres transaction (`OutboxWriter` in `common`). Either both exist or
   neither does. `OutboxWriter` refuses to run outside a transaction, so a caller cannot use it
   wrongly by accident.
2. **Publisher.** A scheduled poller (`OutboxPublisher`, every 100 ms) runs:
   `SELECT ... FROM outbox WHERE published_at IS NULL ORDER BY seq LIMIT 100 FOR UPDATE SKIP LOCKED`.
   It sends the batch to Kafka (key = aggregateId = reservationId), waits for each broker ack
   in order, and only then sets `published_at`. `SKIP LOCKED` lets two instances poll at once
   without sending the same row twice in the normal case, and without blocking each other.
3. **Delivery is at-least-once, so consumers dedupe.** If the publisher dies after the broker
   ack and before the `published_at` update commits, the row is sent again with the same
   `eventId`. Every consumer goes through `IdempotentConsumer` (`common`): it inserts the
   `eventId` into `processed_message` and applies the effect in the SAME transaction. A
   duplicate hits the primary key, inserts 0 rows, and is skipped.
4. **Order is by `seq`, an identity column, not `created_at`.** Found while testing: rows
   written in one transaction all get the same `created_at` (Postgres `now()` is the
   transaction start time), so `ORDER BY created_at` shuffled them. Migrations `V2/V3__outbox_publish_order.sql`
   add `seq`. Known limit: `seq` is assigned at insert, not at commit. Two transactions that
   overlap can commit in the opposite order of their `seq`, so a later poll can publish a row
   with a lower `seq` after a higher one. This only matters across different reservations,
   and the topic key keeps each reservation's own events in order on one partition.
5. **`common` now depends on Spring JDBC, Spring Kafka and Micrometer.** ADR 0001 said `common`
   had no Spring dependency. The outbox and inbox are exactly the helpers CLAUDE.md puts in
   `common`, and writing them against raw JDBC and the raw Kafka client would duplicate what
   Spring already does well. `common` still holds no business logic. Services opt in with
   `@Import(OutboxAndInboxConfiguration.class)`.

Metrics: `outbox.publish.lag` (time from insert to broker ack, p50/p95/p99), `outbox.pending`,
`outbox.published`, `outbox.publish.failures`.

## Alternatives rejected

| Option | Why not |
|---|---|
| Two-phase commit (XA) across Postgres and Kafka | Kafka does not take part in XA. Even where XA works, a coordinator crash leaves participants holding locks "in doubt" until someone intervenes. It is slower, and fewer people can operate it. |
| Kafka transactions (`transactional.id`) | They make several Kafka writes atomic with each other, not with a Postgres commit. The DB-then-Kafka gap is still there. |
| Send first, then commit | Reverses the bug: the event says a reservation exists that may roll back. Consumers would act on things that never happened. |
| Send in an after-commit hook | Still two steps. A crash after commit and before the hook loses the event, exactly as in the naive version. |
| Change data capture (Debezium) | Reads the WAL instead of polling, which gives lower latency. Out of scope by CLAUDE.md rule 10, and polling is easier to explain and test. |

## Consequences

- No lost events: the demo, with the publisher crashing mid-batch, delivered all 100.
- Duplicates are normal, not exceptional. The same demo put 20 duplicate copies on the topic
  (2 crashes x batch of 10, because a crash rolls back the whole batch's `published_at`
  update). Every consumer MUST be idempotent; this is CLAUDE.md rule 3, and not optional.
- Event latency includes the poll interval (100 ms plus up to one batch). Fine for a
  reservation flow; the lag timer shows it.
- The `outbox` table grows. Published rows need a cleanup job. Not built yet: no phase calls for
  it, and the partial index `WHERE published_at IS NULL` keeps the poll fast meanwhile.

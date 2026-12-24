# 01: Architecture (the picture in your head)

## Services and what each one OWNS

| Service | Owns (its own DB) | Job |
|---|---|---|
| gateway | Redis only | JWT validation, rate limiting, routing, trace start |
| inventory-service | slots, slot_holds | Capacity truth. Holds and releases slots. |
| reservation-service | reservations, saga state | The orchestrator. Decides what happens next. |
| payment-service | payments | Charges (a fake provider with chaos switches). Idempotent. |
| notification-service | notifications | Consumes final events, "sends" email (log). Pure consumer. |

Rule: **a service never reads another service's database.** It only talks via HTTP (one deliberate call) or events.

## Happy path

```mermaid
sequenceDiagram
  participant C as Client
  participant G as Gateway
  participant R as Reservation
  participant I as Inventory
  participant P as Payment
  participant N as Notification
  C->>G: POST /reservations (Idempotency-Key)
  G->>R: forward (rate limited, JWT ok)
  R->>R: txn: save PENDING + outbox(ReservationRequested)
  R-->>C: 202 + reservationId
  R->>I: (event) ReservationRequested
  I->>I: txn: conditional UPDATE available-1, hold row, outbox(SlotHeld)
  I->>R: (event) SlotHeld
  R->>R: txn: status SLOT_HELD, outbox(PaymentRequested)
  R->>P: (event) PaymentRequested
  P->>P: txn: charge (idempotent), outbox(PaymentSucceeded)
  P->>R: (event) PaymentSucceeded
  R->>R: txn: CONFIRMED, outbox(ReservationConfirmed)
  R->>N: (event) ReservationConfirmed
```

## Failure path (compensation)

`PaymentFailed` -> Reservation sets `PAYMENT_FAILED`, emits `ReleaseSlot` -> Inventory increments `available` and marks hold `RELEASED`, emits `SlotReleased` -> Reservation sets `CANCELLED`.
If release itself keeps failing: retry with backoff, then `COMPENSATION_FAILED` + DLQ + alert. A human replays it.

## The ONE synchronous call (on purpose)

Reservation calls Inventory over HTTP for a quick `GET /slots/{id}/availability` pre-check before accepting a request. This exists so there is a real sync dependency to protect with timeouts, circuit breaker and bulkhead (failure mode 8). Everything else is async.

## Outbox + inbox (the reliability core)

```
Service A transaction:           Publisher (poller):            Service B consumer transaction:
 business row  +  outbox row  -> SELECT ... FOR UPDATE            check processed_message(eventId)
 (one COMMIT, atomic)             SKIP LOCKED -> send to Kafka     if seen: skip
                                  -> mark sent                     else: apply effect + insert
                                                                   processed_message (one COMMIT)
```
Outbox guarantees "if the DB committed, the event WILL be sent (at least once)". Inbox guarantees "applying it twice has the effect of once".

## Redis: 5 jobs (none is a source of truth)

1. **Rate limiting** (gateway): distributed token bucket, per-user strict and per-IP looser.
2. **Cache-aside** for `GET /slots/{id}`: TTL jitter, single-flight lock, negative cache.
3. **Idempotency-key store**: `SET key NX` with an `IN_PROGRESS` marker then the stored response. Postgres unique constraint on `idempotency_key` is the durable backstop.
4. **Refresh-token denylist**: revoked `jti` with TTL equal to token expiry.
5. **Fast-path capacity guard**: an atomic counter that rejects obviously-full requests before they hit Postgres. Reconciled from Postgres on startup and periodically. If it lies, Postgres still decides.

If Redis is down: rate limiting fails open with a log, cache is skipped, idempotency falls back to the DB constraint, the guard is skipped. Test this ("Redis killed mid-load, zero data corruption").

## Data per service (minimum)

- inventory: `slot(id, capacity, available, version)`, `slot_hold(reservation_id PK, slot_id, status, expires_at)`, `outbox`, `processed_message`
- reservation: `reservation(id, user_id, slot_id, amount, status, idempotency_key UNIQUE, version)`, `outbox`, `processed_message`
- payment: `payment(id, reservation_id UNIQUE, status, amount, provider_ref)`, `outbox`, `processed_message`
- notification: `notification(id, reservation_id, type, status)`, `processed_message`

## Deployment shape

Local: docker compose (dev), k3d (Kubernetes demo). Cloud: a **two-service subset** (gateway + reservation, or inventory + reservation) on one free-tier EC2 running k3s. State this honestly; do not claim the full system runs on AWS.

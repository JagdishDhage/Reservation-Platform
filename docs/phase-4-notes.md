# Phase 4 notes: gateway, Redis's five jobs, cache stampede (failure mode 6)

## What was built

1. A **gateway** (Spring Cloud Gateway, servlet flavour) in front of inventory and reservation. `POST /auth/login` issues demo tokens; every other call needs a valid access JWT. It forwards the user as `X-User-Id` and starts a trace (`traceparent`).
2. **Rate limiting** with Bucket4j on Redis: strict per user, looser per IP, 429 with `Retry-After`.
3. **Refresh tokens** rotate on every use; a revoked token's id sits in a Redis **denylist** until the token would have expired.
4. A **cache** for `GET /slots/{id}`: naive version behind `demo.naive.cache-stampede`, fixed version with single-flight, TTL jitter and a negative cache.
5. A **capacity guard** in Redis that rejects obviously full slots early, plus a demo that stops Redis under traffic and shows nothing breaks.

Words used below:
- **JWT**: a signed token. Anyone with the key can check that the gateway issued it and that nobody changed it.
- **Access / refresh token**: the access token (15 min) goes with every call. The refresh token (7 days) is only used to get new tokens.
- **jti**: the JWT's unique id. The denylist stores revoked `jti`s.
- **Token bucket**: a bucket holds up to N tokens and refills over time; every request takes one. Empty bucket = 429.
- **Cache-aside**: read the cache; on a miss, read the database and put the result in the cache.
- **Cache stampede**: a popular cache entry expires and every reader misses at the same moment, so all of them query the database at once.
- **Single-flight**: on a miss, only one reader rebuilds the entry; the others wait for its result.
- **Fail open / fail closed**: when a check cannot run, let the request through (open) or refuse it (closed).

```mermaid
sequenceDiagram
    participant C as client
    participant G as gateway
    participant RD as Redis
    participant I as inventory
    participant DB as Postgres (inventory)
    C->>G: GET /slots/{id} + Bearer access token
    G->>G: verify JWT (signature, expiry, issuer, typ=access)
    G->>RD: take 1 token: IP bucket, user bucket (Redis down: allow + warn)
    alt a bucket is empty
        G-->>C: 429 + Retry-After
    else allowed
        G->>I: forward, X-User-Id = token's user, traceparent
        I->>RD: GET slot:view:{id}
        alt hit
            RD-->>I: cached slot
        else miss (or Redis down)
            I->>RD: SET slot:view:lock:{id} NX (one rebuilder wins)
            I->>DB: SELECT slot (only the winner)
            I->>RD: SET slot:view:{id}, TTL 30 s +-20%
        end
        I-->>G: 200 slot
        G-->>C: 200 slot
    end
```

## Results (real runs, details in `docs/results/results.md`)

| `make demo-cache-stampede`, 1000 readers, one hot key expires, 3 rounds | Naive | Fixed |
|---|---|---|
| Postgres queries per expiry, Postgres slow (300 ms) | 1000, 1000, 1000 | 1, 1, 1 |
| Postgres queries per expiry, Postgres fast (~1 ms) | 24, 1000, 106 | 1, 1, 1 |
| read p99, Postgres slow | 249-274 ms | 203-224 ms |

The naive count with fast Postgres jumps around because it depends on whether the first rebuild
lands before the other readers ask. With slow Postgres, which is when it matters, every reader
misses.

| `make demo-redis-down`, 15 s per phase | BEFORE | DURING (Redis stopped) | AFTER |
|---|---|---|---|
| requests / 2xx / 429 / 5xx | 1534 / 777 / 757 / 0 | 1370 / 1370 / 0 / 0 | 1446 / 924 / 522 / 0 |
| token refresh | 200 | 503 | 200 |

After the run: 1201 idempotency keys, 1201 reservations, 0 keys with more than one reservation,
all 1201 CONFIRMED, capacity invariant true, 0 leaked seats. Rate limiting came back 8.6 s after
Redis restarted.

## Redis's five jobs, and what happens if Redis is wiped

"Down" means Redis cannot be reached. "Wiped" means it comes back empty (restart without
persistence, `FLUSHALL`, eviction). None of the five is a source of truth, so neither case
corrupts data.

| # | Job | Where | Redis down | Redis wiped |
|---|---|---|---|---|
| 1 | Rate limiting (token buckets) | gateway | Fails open: every request allowed, one warning log per 10 s. Test: `RedisDownTest` | Every bucket starts full again. Clients get one extra burst. |
| 2 | Slot cache (`slot:view:<id>`) | inventory | Skipped, every read goes to Postgres. Test: `SlotCacheTest` | Next reads miss and rebuild, one Postgres query per slot thanks to single-flight. |
| 3 | Idempotency keys (`idem:reservation:<key>`) | reservation | Skipped. The Postgres UNIQUE on `idempotency_key` still allows one reservation per key. Test: `DoubleSubmitTest` (Phase 2) | A retry of an old key reaches Postgres, hits the UNIQUE constraint and gets the original reservation back. |
| 4 | Refresh-token denylist (`auth:denylist:<jti>`) | gateway | Fails closed: `/auth/refresh` answers 503. Access tokens keep working (no Redis needed). Test: `RedisDownTest` | Revoked but unexpired refresh tokens work again. This is the real cost; see "Known limits". |
| 5 | Capacity guard (`guard:slot:<id>:available`) | inventory | Skipped, every hold goes to the conditional UPDATE. Test: `CapacityGuardTest` | Counters are missing, so the guard says nothing until the next reconcile (10 s, and at startup). Holds still go to Postgres. |

## Why each non-obvious decision, and what breaks without it

- **Rate limiting fails open, the denylist fails closed.** A rate limit protects capacity: refusing
  everyone because Redis restarted would turn a cache outage into a full API outage. The denylist
  is a security decision with no other copy: allowing a refresh while it cannot be checked could
  accept a token that was revoked. Without the split you either go down with Redis or quietly
  lose revocation.
- **The gateway strips the incoming `X-User-Id`.** Services trust that header. If the client's copy
  went through, anyone could act as anyone by sending one header. `AuthFlowTest` sends a
  spoofed header and checks the backend sees the token's user, exactly once.
- **A refresh token is not an access token (`typ` claim, two decoders).** Without the check, the
  7-day refresh token could call the API, so a stolen refresh token would be a 7-day API pass.
- **Refresh rotation uses `SET NX` on the old `jti`.** Two refreshes with the same token race; with
  NX exactly one wins (`concurrentRefreshWithOneTokenHasExactlyOneWinner`, 20 racers, one 200).
  With a "check, then add" in two steps, both could pass and a thief would keep a working token
  next to the real user's.
- **Denylist TTL = time the token has left.** After that the token is expired anyway, so the entry
  can go. Without a TTL the denylist grows forever; with a shorter TTL a revoked token comes back
  to life.
- **Per-user and per-IP buckets.** Per user stops one account from hammering the API. Per IP also
  covers requests without a valid token, such as login attempts, which slows down password
  guessing. The IP limit is looser because at a venue many players share one IP.
- **The rate limit runs after JWT validation.** The user is known only after the token is checked.
  A side effect: requests with no or a bad token get 401 before reaching the limiter, so they do
  not spend IP tokens. `/auth/login` is public, so it does spend them.
- **Single-flight lock with a token, released only by its owner.** If the rebuild takes longer
  than the lock's 2 s expiry, someone else may hold the lock by then. Deleting without checking
  the token would free their lock, and a second stampede would start.
- **Waiters give up after 500 ms and read Postgres themselves.** If the rebuilder crashes, its
  readers must not hang. The cost is a little extra load in that rare case.
- **TTL jitter (30 s +-20%).** Entries written together (after a deploy, after a wipe) would
  otherwise all expire in the same second, which is a stampede across many keys.
- **Negative cache (5 s) for unknown slots.** Without it, requests for ids that do not exist go
  to Postgres every time: an easy way to load the database on purpose.
- **Evict after commit (`@TransactionalEventListener`).** Evicting before the commit lets a reader
  cache the old value again in between. The TTL limits how long a stale copy can live.
- **The capacity guard only ever says "full", never "OK".** If the counter says full, we answer
  NO_SLOT without touching Postgres. Otherwise Postgres's conditional UPDATE decides, exactly as
  before. So a counter that is too high costs nothing, and one that is too low wrongly refuses
  holds only until the next reconcile (10 s). `CapacityGuardTest` sets it wrong both ways on
  purpose.
- **A guarded "full" answer first checks whether this reservation already holds a seat.** A
  redelivered `ReservationRequested` must answer `ALREADY_HELD`, not `NO_SLOT`. Otherwise the last
  buyer, whose hold filled the slot, would be told the slot is full.
- **Lettuce `REJECT_COMMANDS`, 500 ms timeouts, Redis left out of health checks.** Without
  `REJECT_COMMANDS`, a disconnected client queues commands until they time out, so every request
  would wait the full timeout during an outage. Without removing Redis from health, a Redis
  outage would mark every service DOWN.
- **Spring Boot 4.2.1 instead of 4.1.** No Spring Cloud release supports Boot 4.1 (ADR 0006).

## Known limits (honest list)

- **No rate limit while Redis is down.** A production gateway would keep a coarse in-memory limit
  per instance as a fallback.
- **A wiped denylist forgets revocations** until those refresh tokens expire (at most 7 days).
  Durable revocation would need a Postgres table.
- **Demo users are in config** with plain-text passwords. A real system has a user service with
  hashed passwords.
- **The services trust `X-User-Id`.** That is safe only if nothing but the gateway can reach them.
  The local compose file still publishes their ports for tests and demos (ADR 0007).
- **The fixed cache's waiters poll Redis every 10 ms.** That shows in the stampede demo: the fixed
  cache has a higher median read time than a lucky naive read, but its worst case is lower and
  Postgres sees one query instead of hundreds. Redis pub/sub could wake waiters at once; not
  worth the code here.

## Commands

```
make test                 # all tests, including SlotCacheTest, CapacityGuardTest, AuthFlowTest,
                          # RateLimitTest and RedisDownTest
make demo-cache-stampede  # Testcontainers, no stack needed
make demo-redis-down      # builds, starts the stack, stops and restarts Redis in the middle
```

How to read `make demo-cache-stampede`:
- Two blocks: "fast Postgres" (as it is) and "slow Postgres" (a table lock holds every SELECT
  on `slot` for 300 ms, like a slow query). One row per round.
- **pg loads** = Postgres queries made to rebuild ONE expired entry while 1000 readers want it.
  Naive: every reader that misses queries Postgres, up to 1000. Fixed: always 1.
- **p50 / p99 / max ms** = time per read. The naive rows queue behind the 10-connection Postgres
  pool. The fixed rows wait for the single rebuild.

How to read `make demo-redis-down`:
- **BEFORE**: many 429s. The demo sends faster than the per-user limit (100 per 10 s), on purpose.
- **DURING**: 0 in the 429 column and 0 in the 5xx column. Redis is stopped, the limiter lets everything through,
  and the cache, guard and idempotency fall back to Postgres. **token refresh** = 503 (fail closed).
- **AFTER**: 429s are back once the clients reconnect; the line "first 429 ... s after" says when.
- **Correctness**: "keys with >1 reservation" 0, "sagas not finished" 0, invariant true, leaked 0.
- The demo leaves the stack running with these rate limits. `make down` stops it.

By hand (Git Bash), with the stack running:
```
TOKEN=$(curl -s -X POST localhost:8080/auth/login -H 'Content-Type: application/json' \
  -d '{"username":"alice","password":"alice-demo-password"}' | sed 's/.*"accessToken":"\([^"]*\)".*/\1/')
curl -s -X POST localhost:8080/slots -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d '{"capacity":5}'
curl -s localhost:8080/slots/<id> -H "Authorization: Bearer $TOKEN"
curl -s -o /dev/null -w '%{http_code}\n' localhost:8080/slots/<id>     # 401, no token
docker compose -f infra/docker-compose.yml exec redis redis-cli keys '*'
```

## Interview questions

1. **Redis goes down in the middle of the tournament registration. What happens?**
   Nothing breaks, and nothing is wrong afterwards. Rate limiting lets everything through and
   logs a warning. The slot cache and the capacity guard are skipped, so reads and holds go to
   Postgres. Idempotency relies on the Postgres unique constraint. Only token refresh is refused
   (503), and access tokens keep working for up to 15 minutes. Measured: Redis stopped for 15 s
   under traffic, 0 errors, 0 duplicate reservations, 0 leaked seats.

2. **Why does rate limiting fail open but the denylist fail closed?**
   Ask what a wrong "yes" costs. A wrong "yes" from the rate limiter lets a few extra requests
   through, which the system can absorb. A wrong "yes" from the denylist accepts a revoked token,
   which is a security hole. So the limiter allows when unsure, and the denylist refuses when
   unsure.

3. **What is a cache stampede, and how did you fix it?**
   A popular entry expires and all readers miss at once, so they all query the database at the
   same moment. Measured: with Postgres slowed to 300 ms, all 1000 readers queried Postgres for
   one expiry with the naive cache. Three fixes:
   - Single-flight: one reader takes a short Redis lock and rebuilds; the others wait for it.
     Measured: 1 query per expiry.
   - TTL jitter, so entries do not all expire together.
   - A short negative cache, so unknown ids do not reach Postgres each time.

4. **Your capacity guard is in Redis. Isn't that a second source of truth?**
   No. It can only say "full", and only to skip work. Every hold that gets past it still runs the
   conditional `UPDATE ... WHERE available > 0` in Postgres. If the counter is too high, Postgres
   refuses as before. If it is too low, some holds are wrongly refused until the reconcile job
   resets it from Postgres (every 10 s). It never causes an oversell; a test sets it wrong on
   purpose to show this.

5. **How do services behind the gateway know who the user is? Could a client fake it?**
   The gateway verifies the JWT and sets `X-User-Id` from the token, after deleting any
   `X-User-Id` the client sent. The services trust that header, which is safe only because
   clients cannot reach them directly. reservation-service also refuses a body `userId` that
   differs from the header (403), and answers 404 for someone else's reservation, so it does not
   reveal which ids exist.

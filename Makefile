# Reservation Platform: everyday commands.
# Needs: Docker (with compose v2), Java 25 and GNU make.
# Works from PowerShell/cmd and from Git Bash/Linux/macOS: recipes are single commands,
# with no shell loops, so they mean the same thing in cmd.exe and in sh.

COMPOSE := docker compose -f infra/docker-compose.yml
ifeq ($(OS),Windows_NT)
# Absolute path with forward slashes: understood by both cmd.exe and Git Bash.
MVN := "$(CURDIR)/mvnw.cmd" -B
else
# Called through sh so it works even if the executable bit was lost on a Windows checkout.
MVN := sh ./mvnw -B
endif

# Prints the response body and HTTP code. 200 = UP, 503 = a component is DOWN,
# 000 = nothing is listening on that port. "-" in front: keep going if one service fails.
HEALTH := curl -s -w " [HTTP %{http_code}]\n"

.PHONY: help build test up infra-up down logs ps health demo-last-slot-race load-last-slot-race load-last-slot-race-run demo-dual-write demo-double-submit demo-duplicate-delivery demo-saga-compensation demo-saga-compensation-run demo-cache-stampede demo-redis-down demo-redis-down-run demo-poison-message replay-dlq demo-cascading-failure demo-cascading-failure-run demo-tracing-drill demo-tracing-drill-run demo-tracing-drill-reset

help:
	@echo make build: compile and package all modules (skips tests)
	@echo make test: run all tests, including Testcontainers (Docker must be running)
	@echo make up: build jars, start infra + 5 services, wait until all are healthy
	@echo make infra-up: start only infrastructure (run services from your IDE)
	@echo make health: print /actuator/health of every service
	@echo make logs: follow logs of all containers
	@echo make ps: show container status
	@echo make down: stop everything and DELETE all data
	@echo make demo-last-slot-race: naive vs fixed vs Redis-lock oversell table (Testcontainers, no stack needed)
	@echo make load-last-slot-race: k6 against the running stack, naive then fixed (run make up first)
	@echo make demo-dual-write: 100 reservations with crashes, naive save-then-send vs outbox
	@echo make demo-double-submit: 50 parallel requests, one Idempotency-Key, naive vs fixed
	@echo make demo-duplicate-delivery: one event handled 100 times, naive consumer vs inbox
	@echo make demo-saga-compensation: 1000 reservations, 30%% payment failures, on the real stack, naive then fixed
	@echo make demo-cache-stampede: 1000 readers on an expiring hot key, Postgres loads naive vs fixed (Testcontainers)
	@echo make demo-redis-down: traffic through the gateway while Redis is stopped and started, on the real stack
	@echo make demo-poison-message: 100 good events + 1 poison on one partition, naive retry-forever vs retry topic + DLQ
	@echo make replay-dlq DLQ=topic ARGS=...: republish selected DLQ records, e.g. ARGS="--group inventory-service --dry-run"
	@echo make demo-cascading-failure: k6 through the gateway while inventory gets 5 s slower, naive vs Resilience4j
	@echo make demo-tracing-drill: payment-service gets 2 s slower; reservations through the gateway; prints the slow span and where to find it in Grafana
	@echo make demo-tracing-drill-reset: payment-service back to normal speed

build:
	$(MVN) package -DskipTests

test:
	$(MVN) verify

# --wait blocks until every container's healthcheck passes (or fails), so "make up"
# finishing successfully means the whole stack is healthy, not just "started".
up: build
	$(COMPOSE) up -d --build --wait
	@$(MAKE) --no-print-directory health

infra-up:
	$(COMPOSE) up -d --wait postgres-inventory postgres-reservation postgres-payment postgres-notification redpanda redis lgtm

# -v removes the volumes: every run starts from an empty database. That is what we want
# for repeatable failure-mode demos.
down:
	$(COMPOSE) down -v --remove-orphans

logs:
	$(COMPOSE) logs -f --tail=100

ps:
	$(COMPOSE) ps

health:
	@echo gateway :8080
	-@$(HEALTH) http://localhost:8080/actuator/health
	@echo inventory-service :8081
	-@$(HEALTH) http://localhost:8081/actuator/health
	@echo reservation-service :8082
	-@$(HEALTH) http://localhost:8082/actuator/health
	@echo payment-service :8083
	-@$(HEALTH) http://localhost:8083/actuator/health
	@echo notification-service :8084
	-@$(HEALTH) http://localhost:8084/actuator/health

# ---- Failure mode 4: last-slot race ---------------------------------------------------

# Demo targets are self-contained Testcontainers runs (Docker must be running, no stack needed).
# -am also builds the modules the service depends on (common). The demo classes are not named
# *Test, so `make test` skips them; -Dtest selects one explicitly.
DEMO = $(MVN) -q -am -Dsurefire.failIfNoSpecifiedTests=false test

# Self-contained: starts its own Postgres + Redis containers, runs 200-thread races against the
# naive, fixed and Redis-lock strategies, and prints the before/after table.
demo-last-slot-race:
	$(DEMO) -pl inventory-service -Dtest=LastSlotRaceDemo

# k6 over real HTTP. Restarts inventory-service in naive mode, measures, then restarts it in
# fixed mode and measures again. Results: loadtest/results/last-slot-race-<mode>.md
load-last-slot-race: build
	@$(MAKE) --no-print-directory load-last-slot-race-run NAIVE=true MODE=naive
	@$(MAKE) --no-print-directory load-last-slot-race-run NAIVE=false MODE=fixed

# One measured run. NAIVE=true|false picks the hold strategy via the container's env var.
load-last-slot-race-run: export DEMO_NAIVE_LASTSLOTRACE = $(NAIVE)
load-last-slot-race-run:
	$(COMPOSE) up -d --build --wait inventory-service
	k6 run --quiet -e MODE=$(MODE) loadtest/last-slot-race.js

# ---- Failure modes 1, 2, 3: dual write, double submit, duplicate delivery -------------

demo-dual-write:
	$(DEMO) -pl reservation-service -Dtest=DualWriteDemo

demo-double-submit:
	$(DEMO) -pl reservation-service -Dtest=DoubleSubmitDemo

demo-duplicate-delivery:
	$(DEMO) -pl inventory-service -Dtest=DuplicateDeliveryDemo

# ---- Failure mode 5: saga compensation ------------------------------------------------

# The chaos run uses the REAL stack (inventory + reservation + payment over Redpanda), not
# Testcontainers: it is the one place all three services run the saga together. It restarts the
# stack with the fake provider declining 30% of charges, first with compensation switched off
# (naive), then on (fixed), and prints status counts, invariant samples and leaked seats.
demo-saga-compensation: build
	@$(MAKE) --no-print-directory demo-saga-compensation-run NAIVE=true MODE=naive
	@$(MAKE) --no-print-directory demo-saga-compensation-run NAIVE=false MODE=fixed

demo-saga-compensation-run: export DEMO_NAIVE_SAGACOMPENSATION = $(NAIVE)
demo-saga-compensation-run: export FAIL_RATE = 0.3
demo-saga-compensation-run:
	$(COMPOSE) up -d --build --wait
	$(DEMO) -pl reservation-service -Dtest=SagaCompensationDemo -Dsaga.demo.mode=$(MODE)

# ---- Phase 4: cache stampede and Redis down -------------------------------------------

# Failure mode 6. Testcontainers (real Redis + Postgres), no stack needed: 1000 concurrent readers
# arrive just as the cached copy of one hot slot expires. Prints Postgres loads per expiry and
# read latency, naive cache-aside vs single-flight + jitter.
demo-cache-stampede:
	$(DEMO) -pl inventory-service -Dtest=CacheStampedeDemo

# Real stack. Rate limits are set so the per-user limit is hit (100 per 10 s per user, IP limit
# out of the way), payments never fail, so every reservation should end CONFIRMED. The demo
# itself runs `docker compose stop redis` and `docker compose start redis` in the middle.
demo-redis-down: build
	@$(MAKE) --no-print-directory demo-redis-down-run

demo-redis-down-run: export RATELIMIT_PER_USER_REQUESTS = 100
demo-redis-down-run: export RATELIMIT_PER_IP_REQUESTS = 100000
demo-redis-down-run: export FAIL_RATE = 0
demo-redis-down-run: export DEMO_NAIVE_SAGACOMPENSATION = false
demo-redis-down-run:
	$(COMPOSE) up -d --build --wait
	$(DEMO) -pl gateway -Dtest=RedisDownDemo

# ---- Phase 5: poison message, DLQ replay, cascading failure ----------------------------

# Failure mode 7. Testcontainers, no stack needed. Two runs: a consumer that retries in place
# forever, then the retry topic + DLQ (and a replay after the "fix").
demo-poison-message:
	$(DEMO) -pl inventory-service -Dtest=PoisonMessageDemo -Dpoison.demo.mode=naive
	$(DEMO) -pl inventory-service -Dtest=PoisonMessageDemo -Dpoison.demo.mode=fixed

# Republish DLQ records to their original topic (against the running stack). Always try
# --dry-run first. Selectors: --event-id <id>[,<id>], --group <consumer group>, --all.
#   make replay-dlq DLQ=reservation.events.dlq ARGS="--group inventory-service --dry-run"
DLQ ?= reservation.events.dlq
replay-dlq:
	$(MVN) -q -pl common compile exec:java -Dexec.mainClass=com.reservationplatform.common.deadletter.DlqReplayer "-Dexec.args=--dlq $(DLQ) $(ARGS)"

# Failure mode 8. Real stack, k6 through the gateway. Rate limits are lifted so they do not hide
# the effect. The k6 script makes inventory's availability endpoint 5 s slower after 15 s and
# heals it after 45 s, while it keeps creating reservations and reading slots.
demo-cascading-failure: build
	@$(MAKE) --no-print-directory demo-cascading-failure-run NAIVE=true MODE=naive
	@$(MAKE) --no-print-directory demo-cascading-failure-run NAIVE=false MODE=fixed

demo-cascading-failure-run: export DEMO_NAIVE_CASCADINGFAILURE = $(NAIVE)
demo-cascading-failure-run: export RATELIMIT_PER_USER_REQUESTS = 1000000
demo-cascading-failure-run: export RATELIMIT_PER_IP_REQUESTS = 1000000
demo-cascading-failure-run: export FAIL_RATE = 0
demo-cascading-failure-run:
	$(COMPOSE) up -d --build --wait
	k6 run --quiet -e MODE=$(MODE) loadtest/cascading-failure.js

# Phase 6, failure mode 9. Restarts payment-service with a 2 s delay in the fake provider, sends a
# few reservations through the gateway, then reads their traces back from Tempo and prints the slow
# span and where to look in Grafana (http://localhost:3000). payment-service STAYS slow, so a person
# can do the drill by hand; demo-tracing-drill-reset makes it fast again.
demo-tracing-drill: build
	@$(MAKE) --no-print-directory demo-tracing-drill-run

demo-tracing-drill-run: export LATENCY_MS = 2000
demo-tracing-drill-run: export FAIL_RATE = 0
demo-tracing-drill-run: export DEMO_NAIVE_SAGACOMPENSATION = false
# The script polls each reservation's status; the demo is not about rate limiting.
demo-tracing-drill-run: export RATELIMIT_PER_USER_REQUESTS = 1000000
demo-tracing-drill-run: export RATELIMIT_PER_IP_REQUESTS = 1000000
demo-tracing-drill-run:
	$(COMPOSE) up -d --build --wait
	k6 run --quiet loadtest/tracing-drill.js

demo-tracing-drill-reset: export LATENCY_MS = 0
demo-tracing-drill-reset:
	$(COMPOSE) up -d --wait payment-service

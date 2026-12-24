# Reservation Platform: everyday commands.
# Needs: Docker (with compose v2), Java 25, GNU make, and a POSIX shell (Git Bash on Windows).

COMPOSE := docker compose -f infra/docker-compose.yml
# Called through sh so it works even if the executable bit was lost on a Windows checkout.
MVN     := sh ./mvnw -B
SERVICES_PORTS := gateway:8080 inventory-service:8081 reservation-service:8082 payment-service:8083 notification-service:8084

.PHONY: help build test up infra-up down logs ps health

help:
	@echo "make build     - compile and package all modules (skips tests)"
	@echo "make test      - run all tests, including Testcontainers (Docker must be running)"
	@echo "make up        - build jars, start infra + 5 services, wait until all are healthy"
	@echo "make infra-up  - start only infrastructure (run services from your IDE)"
	@echo "make health    - print /actuator/health of every service"
	@echo "make logs      - follow logs of all containers"
	@echo "make ps        - show container status"
	@echo "make down      - stop everything and DELETE all data"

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
	@for entry in $(SERVICES_PORTS); do \
		name=$${entry%%:*}; port=$${entry##*:}; \
		printf "%-22s " "$$name"; \
		curl -fs "http://localhost:$$port/actuator/health" || printf "UNREACHABLE"; \
		echo; \
	done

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

.PHONY: help build test up infra-up down logs ps health

help:
	@echo make build: compile and package all modules (skips tests)
	@echo make test: run all tests, including Testcontainers (Docker must be running)
	@echo make up: build jars, start infra + 5 services, wait until all are healthy
	@echo make infra-up: start only infrastructure (run services from your IDE)
	@echo make health: print /actuator/health of every service
	@echo make logs: follow logs of all containers
	@echo make ps: show container status
	@echo make down: stop everything and DELETE all data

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

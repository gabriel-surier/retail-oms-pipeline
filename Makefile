.PHONY: setup env dirs perms init build-etl up up-local network down logs ps clean \
    check-docker-gid print-docker-gid password \
    rebuild build-oms-pg rebuild-oms-pg build-airflow \
    test test-unit test-integration \
    deploy-dev deploy-prod


# Default env files, override if needed
ENV_FILE ?= .env
ENV_DOCKER_FILE ?= .env_docker
# [2026-12-15] Exported so docker-compose.yaml can use ${ENV_DOCKER_FILE:-.env_docker} in env_file:
export ENV_DOCKER_FILE
# Python of the project virtualenv, so make never falls back on the system pytest.
PYTHON ?= venv/bin/python


# DOCKER_GID computed from the socket. := (not =) avoids re-expanding a CLI override as $(shell ...).
DOCKER_GID := $(shell stat -c '%g' /var/run/docker.sock)
export DOCKER_GID

check-docker-gid:
	@test -n "$(DOCKER_GID)" || \
	   (echo "Could not resolve DOCKER_GID. Override: make up DOCKER_GID=<gid>."; exit 1)

# --- Print the resolved value, for a quick unit test ---
print-docker-gid:
	@echo "$(DOCKER_GID)"

# [2026-12-15] airflow-net is external in the compose file: create it on a fresh machine
network:
	@docker network inspect airflow-net >/dev/null 2>&1 || docker network create airflow-net

up: check-docker-gid network
	docker compose --env-file $(ENV_FILE) up -d

rebuild: network
	docker compose --env-file $(ENV_FILE) up --build -d
	docker compose up etl-rop --build -d
	docker compose --env-file $(ENV_FILE) up -d rop-publisher rop-stream
	docker exec airflow-scheduler airflow variables set ROP_ETL_IMAGE retail-oms-etl:dev

# --- Build database for the first time ---
build-oms-pg:
	docker compose up postgres --build -d

# --- Rebuild database for init testing ---
rebuild-oms-pg:
	docker compose down postgres -v
	docker compose up postgres --build -d

# --- Local ps ---
ps:
	docker compose ps

# --- Build airflow ---
build-airflow:
	docker compose up airflow-init --build -d
	docker compose up api-server --build -d
	docker compose up airflow-scheduler --build -d
	docker compose up airflow-dag-processor --build -d

# --- Build the ETL image, tagged for on-demand use by DockerOperator, never a standing container ---
build-etl:
	docker compose --profile build-only build etl-rop

# --- Execute all unit tests with pytest ---
test-unit:
	$(PYTHON) -m pytest $(CURDIR)/tests/unit

# --- Execute all integration tests with pytest ---
test-integration:
	$(PYTHON) -m pytest $(CURDIR)/tests/integration

# --- Execute all tests with pytest ---
test: test-unit test-integration

# --- Print the auto-generated Airflow admin password. Retries: api-server may take a few seconds ---
password:
	@user=$$(docker exec api-server printenv \
	   AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS | cut -d: -f1); \
	tries=0; \
	while [ $$tries -lt 15 ]; do \
	   pass=$$(docker exec api-server python3 -c \
	      "import json,sys; \
	      f='/opt/airflow/simple_auth_manager_passwords.json.generated'; \
	      d=json.load(open(f)); \
	      print(d.get(sys.argv[1], ''))" "$$user" 2>/dev/null); \
	   test -n "$$pass" && break; \
	   tries=$$((tries + 1)); \
	   sleep 2; \
	done; \
	if [ -z "$$pass" ]; then \
	   echo "Password not ready yet, is api-server up? Retry: make password"; \
	   exit 1; \
	fi; \
	echo "Airflow admin user:     $$user"; \
	echo "Airflow admin password: $$pass"

# --- Usage: make deploy-dev [ENV_DOCKER_FILE=...] ---
# --- Same steps as deploy-prod, after starting local postgres and the scheduler like make up. ---
# --- --no-deps: with another env file, compose would recreate postgres and stop the scheduler. ---
deploy-dev: network
	@test -n "$(IMAGE_TAG)" || (echo "IMAGE_TAG empty: git rev-parse failed"; exit 1)
	@test -z "$$(git status --porcelain)" || (echo "Uncommitted changes: commit first"; exit 1)
	docker compose --env-file $(ENV_DOCKER_FILE) --profile build-only build etl-rop
	docker compose --env-file $(ENV_FILE) up -d airflow-scheduler
	docker compose --env-file $(ENV_DOCKER_FILE) up -d --build --no-deps rop-api rop-publisher rop-stream
	docker exec airflow-scheduler airflow variables set ROP_ETL_IMAGE retail-oms-etl:$(IMAGE_TAG)

# --- Image tag = short SHA of the HEAD commit, no manual tag. Only for deploy-dev and deploy-prod. ---
deploy-dev deploy-prod: export IMAGE_TAG ?= $(shell git rev-parse --short HEAD 2>/dev/null)

# --- Usage: make deploy-prod PROD_DB_HOST=<host> PROD_DB_PORT=<port> [ENV_DOCKER_FILE=/srv/secrets/retail-oms.env] ---
deploy-prod:
	@test -n "$(IMAGE_TAG)" || (echo "IMAGE_TAG empty: git rev-parse failed"; exit 1)
	@test -n "$(PROD_DB_HOST)" -a -n "$(PROD_DB_PORT)" || \
	   (echo "Usage: make deploy-prod PROD_DB_HOST=<host> PROD_DB_PORT=<port>"; exit 1)
	docker compose --env-file $(ENV_DOCKER_FILE) --profile build-only build etl-rop
	@docker run --rm --init --network db-net postgres:16-alpine \
	   sh -c 'for i in $$(seq 1 30); do pg_isready -h $(PROD_DB_HOST) -p $(PROD_DB_PORT) && exit 0; sleep 2; done; exit 1' \
	   || (echo "Prod DB KO ($(PROD_DB_HOST):$(PROD_DB_PORT)): deploy aborted"; exit 1)
	docker compose --env-file $(ENV_DOCKER_FILE) up -d --build --no-deps rop-api rop-publisher rop-stream
	docker exec airflow-scheduler airflow variables set ROP_ETL_IMAGE retail-oms-etl:$(IMAGE_TAG)
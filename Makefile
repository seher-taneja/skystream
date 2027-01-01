COMPOSE = docker compose -f deploy/compose.yaml

.PHONY: setup start up down topics smoke logs migrate migrate-status schema-check explain-track pipeline api web

# First time only: settings and the public airport data.
OURAIRPORTS = https://davidmegginson.github.io/ourairports-data
setup:
	test -f .env || cp .env.example .env
	mkdir -p data/ourairports data/recorded
	curl -fsSL -o data/ourairports/airports.csv $(OURAIRPORTS)/airports.csv
	curl -fsSL -o data/ourairports/runways.csv $(OURAIRPORTS)/runways.csv
	@echo "Now put your OpenSky client ID and secret into .env, then: make start"

# Everything except the web page, in containers (the API too).
start:
	cd api && gradle bootJar
	$(COMPOSE) up -d --wait kafka redis timescaledb
	./deploy/create-topics.sh
	$(COMPOSE) --profile pipeline --profile api up -d --build

up:
	docker compose -f deploy/compose.yaml up -d

down:
	$(COMPOSE) --profile "*" down   # keeps volumes; use `docker compose ... down -v` yourself to wipe data

topics:
	./deploy/create-topics.sh

# All Python services: collector, writers, state cache and detectors.
pipeline:
	$(COMPOSE) --profile pipeline up -d --build

# The Java API on http://localhost:8080, with the database password from .env (needs Gradle, Java 25).
api:
	set -a; . ./.env; set +a; cd api && gradle bootRun

# The web page on http://localhost:5173; it forwards /api and /ws to the API.
web:
	cd web && npm ci && npm run dev

smoke:
	./deploy/smoke-test.sh

logs:
	$(COMPOSE) logs -f --tail=100

# Apply any new SQL files in db/migrations/ (also runs as part of `make up`).
migrate:
	$(COMPOSE) run --rm migrate

migrate-status:
	$(COMPOSE) run --rm --entrypoint sh migrate -c 'dbmate --url "postgres://$$POSTGRES_USER:$$POSTGRES_PASSWORD@timescaledb:5432/$$POSTGRES_DB?sslmode=disable" --migrations-dir /db/migrations --no-dump-schema status'

# Check that the running database has the schema the design describes (read-only).
schema-check:
	PSQL_CMD='$(COMPOSE) exec -T timescaledb sh -c "psql -qAt -v ON_ERROR_STOP=1 -U \"\$$POSTGRES_USER\" -d \"\$$POSTGRES_DB\""' ./db/check-schema.sh

# EXPLAIN ANALYZE of the 30-minute flight-track query for the busiest recent aircraft.
explain-track:
	$(COMPOSE) exec -T timescaledb sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" -v ON_ERROR_STOP=1' < db/explain-track.sql

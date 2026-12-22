COMPOSE = docker compose -f deploy/compose.yaml

.PHONY: up down topics smoke logs

up:
	docker compose -f deploy/compose.yaml up -d

down:
	$(COMPOSE) down   # keeps volumes; use `docker compose ... down -v` yourself to wipe data

topics:
	./deploy/create-topics.sh

smoke:
	./deploy/smoke-test.sh

logs:
	$(COMPOSE) logs -f --tail=100

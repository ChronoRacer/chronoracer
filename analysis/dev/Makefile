.PHONY: dev infra-up infra-down

# Full local stack with the PWR closed-track feed.
dev:
	bash dev.sh

infra-up:
	docker compose -p chronoracer-local --project-directory ../../core/dev-only/dev-docker/influx_db -f ../../core/dev-only/dev-docker/kafka/docker-compose.yaml -f ../../core/dev-only/dev-docker/influx_db/docker-compose.yaml up -d

infra-down:
	docker compose -p chronoracer-local --project-directory ../../core/dev-only/dev-docker/influx_db -f ../../core/dev-only/dev-docker/kafka/docker-compose.yaml -f ../../core/dev-only/dev-docker/influx_db/docker-compose.yaml down

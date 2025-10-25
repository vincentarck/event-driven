SHELL := /bin/bash

NETWORK := $(shell basename $$PWD)_default
DB_DSN := postgres://edw:edwpass@postgres:5432/edw?sslmode=disable

compose-up:
	docker compose up -d

compose-down:
	docker compose down

ps:
	docker compose ps

logs:
	docker compose logs -f --tail=100

compose-build:
	docker compose build --no-cache orchestrator

migrate-up:
    docker run --rm --network $(NETWORK) \
      -v $$PWD/migrations:/migrations \
      migrate/migrate \
      -source file:///migrations \
      -database "$(DB_DSN)" up

migrate-down:
	docker run --rm --network $(NETWORK) -v $$PWD/migrations:/migrations migrate/migrate -path=/migrations -database "$(DB_DSN)" down 1

sqlc-generate:
	sqlc generate

verify-db:
	docker compose exec postgres psql -U edw -d edw -c "SELECT 1;"

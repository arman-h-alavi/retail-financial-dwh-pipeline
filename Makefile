-include .env
export
DATASET ?= dev
.PHONY: up down psql test lint run
up:
	@test -f .env || cp .env.example .env
	docker compose up -d --wait postgres
down:
	docker compose down
psql:
	docker compose exec postgres psql -U retail_etl -d retail_$(DATASET)
lint:
	ruff check src tests
test:
	pytest -q
run:
	DATASET=$(DATASET) bash scripts/run_pipeline.sh

-include .env
export
DATASET ?= dev
.PHONY: up down psql test test-docker lint run run-docker airflow-up airflow-down airflow-cli hygiene ports linux-error k8s bench run-docker
up:
	@test -f .env || cp .env.example .env
	docker compose up -d --wait postgres
down:
	docker compose down
psql:
	docker compose exec postgres psql -U retail_etl -d retail_$(DATASET)
test-docker:
	docker compose --profile test run --rm --build test
lint:
	ruff check src tests
test:
	pytest -q
run:
	DATASET=$(DATASET) bash scripts/run_pipeline.sh
# same pipeline inside the one-shot etl container (needs docker/Dockerfile to COPY scripts/ and tools/ into the image)
run-docker:
	@test -f .env || cp .env.example .env
	docker compose up -d --wait postgres
	docker compose --profile etl run --rm --build -T -e DATASET=$(DATASET) etl bash scripts/run_pipeline.sh
airflow-up:
	@test -f .env || cp .env.example .env
	docker compose --profile airflow up -d --build --wait airflow-webserver airflow-scheduler
airflow-down:
	docker compose --profile airflow --profile airflow-cli down
airflow-cli:
	docker compose --profile airflow-cli run --rm airflow-cli $(CMD)
hygiene:
	bash scripts/check_repo_hygiene.sh
ports:
	bash scripts/prove_ports.sh
linux-error:
	bash scripts/linux_error_demo.sh
k8s:
	bash scripts/k8s_lab.sh
bench:
	bash bench/run_benchmark.sh

run-docker:
	docker compose --profile etl run --rm --build -e DATASET=$(DATASET) etl bash scripts/run_pipeline.sh

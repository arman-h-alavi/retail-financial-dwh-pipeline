# Platform & DevOps (Person 5)

Infrastructure for the Retail Financial DWH project: repository skeleton, Docker/Compose, Airflow image, CI, pipeline runner, Kubernetes lab, Linux/network checks and benchmark tooling.

> Scope: only the parts owned by Person 5. Ingestion, DWH, orchestration logic, reconciliation and API are documented in `docs/01`–`docs/04`.

## What was delivered

| Area | Files | Notes |
|---|---|---|
| Repo skeleton | `pyproject.toml`, `requirements.txt`, `src/retail/common/`, `sql/00_common.sql` | `connect`, `db_name`, `data_dir`, `emit_summary` and the `ops.*` tables follow `00_TEAM_CONTRACT.md` |
| Docker / Compose | `docker-compose.yml`, `docker/Dockerfile`, `docker/initdb/01_init.sh` | Pinned tags, healthchecks, named volume, resource limits |
| Airflow | `docker/Dockerfile.airflow`, Compose profile `airflow` | LocalExecutor, PostgreSQL 16 client tools, repo mounted at `/opt/airflow/repo` |
| CI | `.github/workflows/ci.yml`, `scripts/check_repo_hygiene.sh` | Jobs: `test`, `pipeline-dev`, `airflow-image` |
| Pipeline runner | `scripts/run_pipeline.sh` | Batches 1→2→3 with documented exit codes |
| Kubernetes lab | `k8s/`, `scripts/k8s_lab.sh` | kind cluster, PostgreSQL + API |
| Linux / network | `scripts/prove_ports.sh`, `scripts/linux_error_demo.sh` | Port exposure proof, connection and permission error demo |
| Benchmark | `bench/run_benchmark.sh`, `bench/summarize.py`, `scripts/reset_db.sh` | Fixed resources, 3 runs, median (min–max) |
| Docs | `docs/05_devops_bench.md`, `docs/REPORT.md`, `docs/DEFENSE.md` | Report assembly and defense plan |

## Quick start

```bash
cp .env.example .env              # set the passwords
docker compose up -d --wait postgres
docker compose --profile test run --rm --build test          # tests inside the image
docker compose --profile etl run --rm --build -e DATASET=dev etl bash scripts/run_pipeline.sh
```

With `make`: `make up`, `make test-docker`, `make run-docker DATASET=dev`, `make airflow-up`.

## Design decisions

- **Pinned versions only** (`postgres:16.6`, `python:3.11.11-slim`, `apache/airflow:2.10.5-python3.11`); no `latest`. Python stays on 3.11 as required by the team contract.
- **Databases:** `retail_dev`, `retail_standard`, `retail_fixture`, `retail_lab`, `airflow`. dev and standard are never mixed (`DATASET`).
- **Roles:** `retail_etl` (read/write, `CREATEDB`, `REPLICATION` for the CDC lab and backup tests) and `retail_ro` (read-only, used by the API).
- **No public ports:** every published port is bound to `127.0.0.1`.
- **No data or secrets in Git or in images:** `data/` is mounted read-only; `.env` and `k8s/20-secret.yaml` are git-ignored.
- **Fixed resources** (`cpus`, `mem_limit`) so benchmarks are repeatable.

### Ports and DNS

| Service | DNS name | Internal port | Published on host |
|---|---|---|---|
| postgres | `postgres` | 5432 | `127.0.0.1:5432` |
| api | `api` | 8000 | `127.0.0.1:8000` |
| airflow-webserver | `airflow-webserver` | 8080 | `127.0.0.1:8080` |
| airflow-scheduler | `airflow-scheduler` | 8974 (health) | not published |

## `scripts/run_pipeline.sh`

Runs every stage through `retail.ops.run_stage` (so each attempt is recorded in `ops.pipeline_run`), stops at the first failure, then asks the database whether all 12 stages are `SUCCESS`.

```bash
DATASET=dev|standard [BATCHES="1 2 3"] [SKIP_INIT=1] bash scripts/run_pipeline.sh
```

| Exit code | Meaning |
|---|---|
| 0 | all stages of all batches succeeded and the database confirms it |
| 2 | bad `DATASET` / `BATCHES` |
| 10 | missing prerequisite (data files, tools, package) |
| 11 | database not reachable |
| 12 | SHA-256 integrity check failed |
| 13 | init failed |
| 21 / 22 / 23 / 24 | `ingest` / `validate` / `transform` / `reconcile` failed |
| 25 | stage blocked (previous batch incomplete) |
| 30 | database does not show a complete run |
| 130 / 143 | interrupted / terminated |

Verified locally on the dev dataset with the team's real commands (3 batches, 12 stages, exit 0) and with negative cases (exit 2, 10, 11).

## CI (`.github/workflows/ci.yml`)

| Job | What it does |
|---|---|
| `test` | repository hygiene, `ruff`, generates the dev dataset (`--seed 42`), PostgreSQL 16.6 service, same init script as Compose, `pytest`, `docker build` |
| `pipeline-dev` | full pipeline on dev with the real commands |
| `airflow-image` | builds `Dockerfile.airflow` and checks Airflow 2.10.5, `pg_dump` 16 and that `retail` imports |

`scripts/check_repo_hygiene.sh` fails on files over 5 MB, data/binary files (`.gz`, `.parquet`, `.dump`, `.pyc`), `.env`, Kubernetes secrets and common secret patterns.

## Airflow

```bash
make up && make airflow-up         # UI: http://127.0.0.1:8080
make airflow-cli CMD="airflow dags list"
```

Never set `RETAIL_OPS_MOCK` in the service environment.

## Evidence

Scripts write their output to `docs/evidence/`:

| Command | Output |
|---|---|
| `make ports` | `docs/evidence/linux/ports.txt` |
| `make linux-error` | `docs/evidence/linux/connection_error.txt` |
| `make k8s` | `docs/evidence/k8s/` |
| `make bench` | `docs/evidence/bench/` (`environment.txt`, `raw.csv`, `results.md`) |

## Status and limitations

- Implemented and checked: skeleton, contract alignment, Compose configuration (`docker compose config`), init script on PostgreSQL 16, pipeline runner on dev data, hygiene check, unit tests.
- **Not yet run on a Docker host:** image builds, Kubernetes lab, port/error evidence, benchmark and the CI green/red screenshots. Their evidence folders contain only a README until those commands are executed.
- Acceptance tests 3 and 6 still link to evidence produced with the stage double (mock) and must be re-run with real commands.
- Benchmark comparison uses a single variable (`work_mem`). The CSV.gz/Parquet comparison and the Spark comparison were not implemented.
- Docker Hub can be blocked on some networks; see `k8s/README.md` for the mirror workaround.

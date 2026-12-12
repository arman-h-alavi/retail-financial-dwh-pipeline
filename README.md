# Retail Financial DWH

Multi-channel sales warehouse: `raw -> stg -> oltp -> dwh -> mart -> API`, orchestrated batch by batch (Airflow).
Stack: PostgreSQL 16, Python 3.11 + psycopg 3, Airflow 2.10 (LocalExecutor), FastAPI. All image/package versions are pinned.

## Quick start (5 min)
```bash
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt && pip install -e .
cp .env.example .env      # set passwords (never commit .env)
# put the data in place (see "Data" below), then:
make up                   # Postgres (127.0.0.1:5432), DBs + roles + schemas
make test
```
- Never mix dev and standard: choose with `DATASET=dev|standard`.
- Postgres is bound to 127.0.0.1 only. Image tags are pinned; no `latest`.
- Shell scripts need LF line endings (`.gitattributes` enforces it; on Windows use `git config core.autocrlf false` or clone inside WSL).

## Data (never committed)
Two independent datasets, each in its own folder with a `MANIFEST.json`:
```
data/dev/        10,000 sales lines        data/standard/   1,000,000 sales lines
```
Option A: copy the folders `dev/` and `standard/` from the course package into `data/`.
Option B: regenerate them (deterministic, seed 42, output folder must be empty):
```bash
python tools/generate.py retail --rows 10000   --seed 42 --out data/dev
python tools/generate.py retail --rows 1000000 --seed 42 --out data/standard
```
Check them: `python tools/verify_integrity.py data/dev` and `... data/standard` (SHA-256 vs MANIFEST; exit code != 0 on mismatch).

> `sql/00_common.sql` follows contract section 7.5. `ops.v_*` views belong to Person 3.

## Run the pipeline
```bash
make up
make run DATASET=dev              # on the host: init + batches 1,2,3 + completeness check (exit codes: header of scripts/run_pipeline.sh)
make run-docker DATASET=dev       # same, inside the one-shot `etl` container
make run DATASET=standard         # needs data/standard; takes longer
```

## Airflow
```bash
make up                 # postgres first (creates the `airflow` database and roles)
make airflow-up         # builds the image, runs airflow-init, starts webserver + scheduler
# UI: http://127.0.0.1:8080  (user/password: AIRFLOW_ADMIN_* from .env)
make airflow-cli CMD="airflow dags list"
make airflow-down
```
- Executor: LocalExecutor; metadata in database `airflow`; DAGs from `dags/`.
- The repo is **mounted** at `/opt/airflow/repo` (not installed into the image), so a merge needs no rebuild and `dags/` / `retail.ops` always match. The mount includes `.env`: do not share this container or its logs.
- The image has PostgreSQL 16 client tools and psycopg 3 / pytest; `retail` is used from the mounted repo (`PYTHONPATH`).
- Never set `RETAIL_OPS_MOCK` in the service environment.
- Low on RAM? Run Airflow, the CDC lab and the benchmark one at a time.

## Evidence and benchmark
```bash
make hygiene                      # no big files / data / secrets in Git
make ports                        # DB port is 127.0.0.1 only        -> docs/evidence/linux/ports.txt
make linux-error                  # connection + permission error     -> docs/evidence/linux/connection_error.txt
make k8s                          # kind lab                          -> docs/evidence/k8s/
BENCH_REPS=3 BENCH_COMPARE_DS=standard make bench   # -> docs/evidence/bench/ (run it alone; see docs/05_devops_bench.md)
```
Also save `docker compose ps` of a clean start into `docs/evidence/linux/compose_ps.txt`.

## Docs
`docs/REPORT.md` (technical report), `docs/DEFENSE.md` (defense plan), `docs/0X_*.md` (one per team member), `docs/evidence/` (outputs).

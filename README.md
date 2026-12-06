# Retail Financial Data Warehouse & Analytics Pipeline

An end-to-end, containerized Data Engineering platform for multi-channel retail sales (**8 physical POS stores `S01..S08` + 1 Online channel `WEB`**). Built to guarantee exact minor-unit financial reconciliation (`BIGINT`), historical customer tracking via **SCD Type 2**, idempotent batch orchestration in **Apache Airflow**, **PostgreSQL Logical Decoding (CDC)**, and **FastAPI** analytics.

---

## Architecture

```mermaid
flowchart LR
    A["Raw Files<br/>(CSV.gz / JSONL.gz)"] --> B["raw.*<br/>(Immutable Copy)"]
    B --> C["stg.*<br/>(Validation & Reject Reasons)"]
    C --> D["oltp.*<br/>(Normalized 3NF + Constraints)"]
    D --> E["dwh.*<br/>(Star Schema + SCD Type 2)"]
    E --> F["mart.*<br/>(Optimized Analytical Schema)"]
    F --> G["FastAPI & Dashboard<br/>(/health, /api/v1/kpi/*, 3+ Charts)"]

    B -. "Independent SQL Recon<br/>(diff = 0 in minor units)" .-> E
    H["Apache Airflow 2.10<br/>(Batches 01 → 02 → 03)"] -. "Orchestrates & Logs<br/>ops.pipeline_run" .-> B
```

> **Isolated Databases:** `retail_fixture` (quality fixture validation) and `retail_lab` (PostgreSQL Logical Decoding CDC) run strictly separate from `retail_dev` and `retail_standard`.

---

## Fixed Tech Stack

| Layer | Technology | Notes |
| :--- | :--- | :--- |
| **Database** | PostgreSQL 16 (pinned) | Single instance hosting `retail_dev`, `retail_standard`, `retail_fixture`, `retail_lab`, and `airflow`; bound to `127.0.0.1` only |
| **ETL & Testing** | Python 3.11 + `psycopg` v3, `pytest`, `ruff` | Explicit SQL (no ORM); all money in `BIGINT` minor units; UTC timestamps |
| **Orchestration** | Apache Airflow 2.10.x (`LocalExecutor`) | 4-stage DAG (`ingest → validate → transform → reconcile`) with retries & backfill |
| **CDC Lab** | PostgreSQL Logical Decoding (`test_decoding`) | `wal_level=logical`, `REPLICA IDENTITY FULL` on `retail_lab` |
| **API & BI** | FastAPI + Uvicorn | Read-only role (`retail_ro`), parameterized SQL, `/health`, `/dashboard` (3+ charts) |
| **DevOps & Ops** | Docker Compose, GitHub Actions CI, `kind` (K8s), Bash | Pinned tags (no `latest`), health checks, fixed-resource benchmarks |

---

## Quick Start (5-Minute Setup)

1. **Configure environment:**
   ```bash
   cp .env.example .env
   ```
2. **Place datasets locally** (never commit `data/` to Git):
   - Copy provided `dev/` and `standard/` folders into `./data/dev/` and `./data/standard/` (or generate `dev` via `python tools/generate.py retail --rows 10000 --seed 42 --out data/dev`).
3. **Start services & verify:**
   ```bash
   make up
   make test
   make run DATASET=dev
   ```
4. **Check API health:**
   ```bash
   curl [http://127.0.0.1:8000/health](http://127.0.0.1:8000/health)
   ```

---

<!-- ======================================================================= -->
<!-- INTERNAL TEAM SECTION — REMOVE THIS SECTION BEFORE MAKING REPO PUBLIC  -->
<!-- ======================================================================= -->

## Team Workflow, Job Order & Responsibilities (10-Day Sprint)

> **Single Source of Truth:** Read `00_TEAM_CONTRACT.md` and your personal file (`01_person1` .. `05_person5`) before writing any code. Never change contract table/column names, CLI commands, or pinned versions without full team agreement.

### 1. Team Roles, Branches & Owned Paths

| Role | Branch | Core Ownership | Owned Paths |
| :--- | :--- | :--- | :--- |
| **Person 1** | `feat/p1-ingest` | `raw` → `stg` → `oltp`, Manifest SHA-256, Fixture test, OLTP ERD & ACID | `sql/10_raw.sql`, `11_stg.sql`, `12_oltp.sql`, `src/retail/ingest/`, `tests/ingest/`, `docs/01_ingest_oltp.md` |
| **Person 2** | `feat/p2-dwh` | Star Schema (`dwh.*`), SCD Type 2 (500 changes), Cross-batch returns, 4 Queries, Record Trace | `sql/20_dwh.sql`, `sql/queries/`, `src/retail/dwh/`, `scripts/trace_record.sql`, `tests/dwh/`, `docs/02_dwh_scd.md` |
| **Person 3** | `feat/p3-ops` | Airflow 4-stage DAG, `run_stage.py`, Backfill recovery, CDC lab, RCA, Backup/Restore | `dags/`, `cdc_lab/`, `sql/90_cdc_lab.sql`, `src/retail/ops/`, `scripts/test_*.sh`, `scripts/backup_restore.sh`, `tests/ops/`, `docs/03_orchestration_cdc.md` |
| **Person 4** | `feat/p4-recon-api` | Independent `raw` vs `dwh` Reconciliation, `mart.*`, `EXPLAIN` optimization, FastAPI & 3+ Charts | `sql/40_mart.sql`, `sql/recon/`, `src/retail/{recon,mart,api}/`, `scripts/snapshot_kpis.sql`, `tests/{recon,api}/`, `docs/04_recon_api.md` |
| **Person 5** | `feat/p5-platform` | Day 1 Skeleton, Docker/Compose, CI, K8s lab (`kind`), Linux/Bash, Benchmarks, `REPORT.md` & `DEFENSE.md` | Root files, `docker/`, `docker-compose.yml`, `.github/`, `k8s/`, `bench/`, `tools/`, `sql/00_common.sql`, `src/retail/common/`, `scripts/run_pipeline.sh`, `tests/common/`, `docs/05_devops_bench.md`, `docs/REPORT.md`, `docs/DEFENSE.md` |

---

### 2. Team Build & Handoff Order

```mermaid
flowchart TD
    S1["Step 1 — Person 5 (Day 1 — Blocks Everyone)<br/>Repo skeleton, Postgres Compose, 00_common.sql, retail.common"]
    S1 --> S2["Step 2 — Person 3 (Day 2)<br/>Airflow + CDC specs to P5; DAG with stubs"]
    S1 --> S3["Step 3 — Person 1 (Day 3)<br/>raw → stg → oltp & ingest commands"]
    S1 --> S4P["Parallel Prep<br/>P2 drafts DWH; P4 drafts recon on dummy data"]

    S3 --> S4["Step 4 — Person 2 (Day 5)<br/>dwh (SCD2, FactSales, FactReturns)"]
    S4P --> S4
    S4 --> S5["Step 5 — Person 4 (Day 5–6)<br/>Independent recon, mart, snapshot_kpis, API & Dashboard"]
    S2 -- "ops.v_last_success" --> S5

    S2 --> S6["Step 6 — Person 3 (Day 6–7)<br/>Wire real P1/P2/P4 cmds into DAG, Batch 2 rerun, Kill+Backfill, CDC, RCA, Backup"]
    S5 --> S6

    S6 --> S7["Step 7 — Person 4 & 5 (Day 7–10)<br/>standard (1M rows), EXPLAIN, Benchmarks, CI, K8s, Linux, REPORT.md & Defense"]
```

---

### 3. Detailed 10-Day Build Schedule

| Order | Deliverable | Owner | Unblocks / Feeds Into | 10-Day Target |
| :---: | :--- | :--- | :--- | :---: |
| **1** | **Day 1 Skeleton:** Repo folders, pinned `requirements.txt`, `src/retail/common/`, `sql/00_common.sql`, Postgres Compose + init DBs/roles, `Makefile`, `.gitignore`, `.gitattributes` | **Person 5** | Everyone (P1–P4) | **Day 1** |
| **2** | **Airflow & CDC Specs:** Airflow image/packages/volumes + Postgres `wal_level=logical` settings | **Person 3** | Person 5 (full Compose) | **Day 2** |
| **3** | **Raw, Staging & OLTP:** `10_raw.sql`, `11_stg.sql`, `12_oltp.sql`, `retail.ingest load\|validate` on `dev` | **Person 1** | Person 2 (`oltp.*`), Person 4 (`raw.*`), Person 3 | **Day 3** |
| **4** | **Quality Fixture & Manifest:** `retail.ingest fixture` (`retail_fixture`) + SHA-256 verification (`AT-1`, `AT-2`) | **Person 1** | Person 5 (CI) | **Day 4** |
| **5** | **DWH, SCD2 & Queries:** `20_dwh.sql`, `retail.dwh load --batch N` (`AT-5`, `AT-3`), 4 queries + `trace_record.sql` | **Person 2** | Person 4 (`dwh.*`), Person 3 (`dwh load`) | **Day 5** |
| **6** | **Observability & DAG:** `run_stage.py`, `ops.v_last_success`, `ops.v_pipeline_status`, 4-stage Airflow DAG | **Person 3** | Person 4 (`/health`), Everyone | **Day 5** |
| **7** | **Recon, Mart & Snapshot:** `retail.recon run` (`AT-4`), `retail.mart refresh`, `scripts/snapshot_kpis.sql` | **Person 4** | Person 3 (DAG & rerun diff) | **Day 5** |
| **8** | **FastAPI & Dashboard:** `/health`, `/api/v1/kpi/*`, `/dashboard` (3+ charts) | **Person 4** | Person 5 (Health Check, CI, K8s) | **Day 6** |
| **9** | **Full `dev` Integration:** 3 Batches via Airflow, Batch 2 rerun (`AT-3`), ETL kill + Backfill (`AT-6`); **All 7 ATs green on `dev`** | **Person 3** *(+ P1/P2/P4)* | Unlocks `standard` run | **Day 6** |
| **10** | **Isolated Labs & Ops:** CDC lab (`AT-7`), RCA, Backup/Restore (**P3**); Full Compose, CI, K8s lab, `run_pipeline.sh` (**P5**) | **Person 3 & 5** | `docs/evidence/` & Report | **Day 7** |
| **11** | **`standard` (1M rows), Optimization & Benchmarks:** Full `standard` run; `EXPLAIN` before/after (**P4**); fixed-resource benchmarks + Parquet/config comparison (**P5**) — **Feature Freeze** | **Person 4 & 5** *(All verify)* | Final Report | **Day 8** |
| **12** | **Report & Defense:** All members deliver `docs/0X_*.md`; **P5** compiles `REPORT.md` & `DEFENSE.md`; rehearse live record trace (`L000002534` / `R000000155` / `C0000327`) | **Person 5** *(All)* | Submission | **Days 9–10** |

---

### 4. Runtime Pipeline Order (Per Batch `01` → `02` → `03`)

Every batch executes sequentially inside Airflow (`max_active_runs=1`, `depends_on_past=True`) wrapped by `retail.ops.run_stage`:

| Step | DAG Stage | Exact Command | Owner | Purpose |
| :---: | :--- | :--- | :--- | :--- |
| **0** | *(Init)* | `python -m retail.ingest init` → `retail.dwh init` → `retail.mart init` | **P1 / P2 / P4** | Idempotent table creation (`IF NOT EXISTS`) |
| **1** | `ingest` | `python -m retail.ingest load --batch N` | **Person 1** | SHA-256 check vs `MANIFEST.json`; loads Batch `N` (+ ref tables) into `raw.*` |
| **2** | `validate` | `python -m retail.ingest validate --batch N` | **Person 1** | `raw` → `stg` (logs `VALID`/`DUPLICATE`/`REJECTED`) → `oltp`; applies customer changes `< period_end(N)` |
| **3a** | `transform` | `python -m retail.dwh load --batch N` | **Person 2** | `oltp` → `dwh` (SCD2 `dim_customer`, upserts `fact_sales` & `fact_returns`) |
| **3b** | `transform` | `python -m retail.mart refresh` | **Person 4** | Rebuilds `mart.*` analytical tables in one transaction |
| **4** | `reconcile` | `python -m retail.recon run --batch N` | **Person 4** | Independent SQL on `raw.*` vs `dwh.*` up to Batch `N`; fails if any `diff != 0` |

---

### 5. Acceptance Tests (`dev` & `standard`)

| ID | Acceptance Test | Primary Owner | Collaborators |
| :---: | :--- | :--- | :--- |
| **AT-1** | Record counts match `MANIFEST.json` | **Person 1** (`raw`/`stg`/`oltp`) | Person 2 (`fact_*`) |
| **AT-2** | Fixture = 1 `VALID`, 1 `DUPLICATE`, 3 `REJECTED` (isolated in `retail_fixture`) | **Person 1** | — |
| **AT-3** | Rerunning Batch 2 leaves all counts, sums, and `(line_id, customer_sk)` unchanged | **Person 2** (logic) | P1 (`ingest`), P3 (DAG), P4 (Snapshot) |
| **AT-4** | Independent financial reconciliation `diff = 0` in minor units (Total/Channel/Batch) | **Person 4** | — |
| **AT-5** | 500 customer segment changes stored as non-overlapping half-open SCD2 intervals | **Person 2** | Person 1 (`customer_segment_history`) |
| **AT-6** | Recovery via Backfill after forced ETL interruption equals clean run | **Person 3** | — |
| **AT-7** | 3 CDC events (`INSERT`, `UPDATE`, `DELETE`) captured in `retail_lab` | **Person 3** | Person 5 (`wal_level=logical`) |

---

### 6. Git, Kanban & Collaboration Rules

- **Branching & PRs:** Work only on your assigned branch (`feat/p1-ingest` .. `feat/p5-platform`). Merge to `main` only via Pull Request with green CI and peer review.
- **Kanban Automation:** Drag your Issue to **In Progress** (max 2 per person) when starting, to **In Review** when opening a PR, and include `Closes #<issue_number>` in the PR description so GitHub automatically moves it to **Done** upon merge.
- **Strict Hygiene:** Never commit `data/`, `*.csv`, `*.jsonl`, `*.gz`, `*.parquet`, `*.dump`, or `.env`. Keep `.gitattributes` (`*.sh text eol=lf`) intact so Bash scripts work across Windows and Ubuntu.

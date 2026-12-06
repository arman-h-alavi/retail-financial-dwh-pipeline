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
| **Person 1** | `feat/p

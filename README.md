# Retail Financial Data Warehouse & Analytics Pipeline

An end-to-end, containerized Data Engineering platform designed for multi-channel retail sales (8 physical stores + online channel). Built to guarantee exact minor-unit financial reconciliation, historical customer tracking via SCD Type 2, and reproducible batch orchestration.

## Architecture
`Raw (CSV/JSONL.gz)` → `Staging (Validation & Audit)` → `PostgreSQL OLTP` → `Airflow ETL` → `Star Schema (DWH)` → `FastAPI & BI Dashboards`

## Key Features
- **Data Integrity & Quality:** SHA-256 manifest verification, immutable raw layer, and isolated quality fixture testing (valid, duplicate, and rejected records logged with reasons).
- **Dimensional Modeling & SCD Type 2:** Star Schema (`FactSales`, `FactReturns`, `DimCustomer`, `DimProduct`, `DimDate`, `DimStore`) with half-open `[valid_from, valid_to)` non-overlapping intervals for customer segment changes.
- **Financial Accuracy:** All monetary calculations performed in `BIGINT` minor units with cross-batch return attribution to the original sale's customer version.
- **Orchestration & CDC:** 4-stage Apache Airflow DAG (Ingest → Validate → Transform → Reconcile) with idempotent backfills, run observability, and a PostgreSQL Logical Decoding CDC lab.
- **DevOps & Performance:** Docker Compose with pinned versions and health checks, GitHub Actions CI, local Kubernetes lab, and `EXPLAIN` query optimization / Parquet benchmarks.

## Tech Stack
- **Storage & Modeling:** PostgreSQL, Star Schema, SCD Type 2, Parquet
- **Orchestration & Streaming:** Apache Airflow, PostgreSQL Logical Decoding (CDC)
- **Backend & Visualization:** Python, FastAPI, SQL
- **Infrastructure:** Docker, Docker Compose, GitHub Actions, Kubernetes, Linux/Bash

## Quick Start
1. Copy `.env.example` to `.env` and configure local credentials.
2. Start the stack: `docker compose up -d`
3. Verify service health: `curl http://localhost:8000/health`

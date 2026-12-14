<p align="center">
  <a href="#persian-version">نسخه‌ی فارسی</a> &nbsp;•&nbsp; <a href="#english-version">English Version</a>
</p>

<div dir="rtl" id="persian-version">

# انبار داده‌ی مالی و خط لوله‌ی تحلیلی خرده‌فروشی (Retail Financial DWH)

پیاده‌سازی کامل و کانتینری یک سامانه‌ی مهندسی داده برای پایش و تحلیل فروش چندکاناله‌ی خرده‌فروشی (**۸ شعبه‌ی حضوری `S01..S08` و ۱ کانال آنلاین `WEB`**)؛ طراحی‌شده برای تضمین تطبیق مالی دقیق تا آخرین واحد خرد (`BIGINT`)، نگهداری تاریخچه‌ی تغییر بخش مشتریان با **SCD نوع ۲**، ارکستریشن تکرارپذیر در **Apache Airflow**، آزمایشگاه **PostgreSQL Logical Decoding (CDC)** و سرویس تحلیلی **FastAPI**.

## ۱. معماری و جریان داده

<div dir="ltr">

```text
Raw Files (CSV.gz / JSONL.gz + MANIFEST.json SHA-256)
   │
   ▼
[ raw.* ]   Immutable landing zone (all TEXT columns, UPDATE forbidden via trigger)
   │
   ▼
[ stg.* ]   Validation & quarantine (VALID / DUPLICATE / REJECTED + reject_reason)
   │
   ▼
[ oltp.* ]  Normalized 3NF operational model (PK/FK/CHECK + customer_segment_history)
   │
   ▼
[ dwh.* ]   Dimensional Star Schema (fact_sales, fact_returns, dim_customer SCD Type 2)
   │
   ▼
[ mart.* ]  Pre-aggregated analytical marts (1021.98 ms → ~1.54 ms on 1M-row standard)
   │
   ▼
[ FastAPI & Dashboard ]  Read-only API (retail_ro) + offline 3-chart BI dashboard
```

</div>

- **ارکستریشن:** Apache Airflow `2.10.5` (`LocalExecutor`) سه Batch بیست‌روزه (`01 → 02 → 03`) را به‌صورت ترتیبی در چهار مرحله (`ingest → validate → transform → reconcile`) با قابلیت Retry، Backfill و مشاهده‌پذیری در `ops.*` اجرا می‌کند.
- **پایگاه‌داده‌های ایزوله:** `retail_dev` (۱۰ هزار قلم)، `retail_standard` (۱ میلیون قلم)، `retail_fixture` (آزمون کیفیت)، `retail_lab` (آزمایشگاه CDC) و `airflow` (متادیتای Airflow) — داده‌های `dev` و `standard` هرگز در یک پایگاه‌داده ترکیب نمی‌شوند.
- **استک فنی قفل‌شده:** PostgreSQL `16.6` (تنظیم روی UTC و `wal_level=logical`)، Python `3.11`، `psycopg 3.2.3` (SQL صریح بدون ORM)، FastAPI `0.115.6`، Uvicorn `0.32.1`، Pytest `8.3.4` و Ruff `0.8.4`.

---

## ۲. راه‌اندازی سریع (Quick Start)

### پیش‌نیازها و محیط پایتون

<div dir="ltr">

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pip install -e .
cp .env.example .env   # رمزهای محلی را تنظیم کنید (فایل .env هرگز Commit نمی‌شود)
```

</div>

### تولید یا راستی‌آزمایی داده‌ها (در Git ذخیره نمی‌شوند)

<div dir="ltr">

```bash
python tools/generate.py retail --rows 10000   --seed 42 --out data/dev
python tools/generate.py retail --rows 1000000 --seed 42 --out data/standard
python tools/verify_integrity.py data/dev
python tools/verify_integrity.py data/standard
```

</div>

### اجرای سرویس‌ها و خط لوله

<div dir="ltr">

```bash
make up                       # اجرای Postgres 16.6 روی 127.0.0.1:5432
make test                     # اجرای تست‌های واحد و یکپارچه
make run DATASET=dev          # اجرای کامل ۳ Batch روی dev (یا DATASET=standard)
make airflow-up               # اجرای Airflow UI روی [http://127.0.0.1:8080](http://127.0.0.1:8080)
docker compose --profile api up -d --build api   # اجرای API روی [http://127.0.0.1:8000/dashboard](http://127.0.0.1:8000/dashboard)
```

</div>

---

## ۳. سرویس‌ها و دستورهای کلیدی عملیاتی

| دستور / Endpoint | کاربرد |
| :--- | :--- |
| `GET /health` | بررسی سلامت سرویس، اتصال دیتابیس و `last_success` از `ops.v_last_success` |
| `GET /api/v1/kpi/{summary,by-category,timeseries,return-rate}` | شاخص‌های کلیدی مالی با فیلتر تاریخ و کانال (واحد خرد `BIGINT`، نقش `retail_ro`) |
| `GET /dashboard` | داشبورد تعاملی آفلاین شامل ۳ نمودار تحلیلی |
| `make lint` / `make hygiene` | بررسی استاندارد کد با Ruff و گارد بهداشت مخزن (مسدودسازی `.env`، داده و فایل بالای ۵ مگابایت) |
| `make ports` / `make linux-error` | اثبات محدودسازی پورت دیتابیس به `127.0.0.1` و تشخیص خطاهای اتصال/دسترسی در لینوکس |
| `make k8s` | استقرار محلی Postgres و API روی خوشه‌ی Kubernetes (`kind`) در `docs/evidence/k8s/` |
| `BENCH_COMPARE_DS=standard make bench` | بنچمارک با منابع ثابت (`dev` ×۳، `standard` ×۳ و `work_mem=64MB` ×۳) |
| `psql -U retail_etl -d retail_dev -v line_id="'L000002534'" -f scripts/trace_record.sql` | ردگیری سرتاسری یک رکورد از لایه‌ی `raw` تا `KPI` |

---

## ۴. آزمون‌های پذیرش و مستندات

هر ۷ آزمون پذیرش (`AT-1` تا `AT-7`) روی هر دو مقیاس `dev` (۱۰ هزار قلم) و `standard` (۱ میلیون قلم) با شواهد واقعی در `docs/evidence/` تایید شده‌اند:

- **گزارش جامع فنی:** [`docs/REPORT.md`](docs/REPORT.md)
- **سناریوی جلسه‌ی دفاع:** [`docs/DEFENSE.md`](docs/DEFENSE.md)
- **مستندات ماژول‌ها:** [`01_ingest_oltp.md`](docs/01_ingest_oltp.md) · [`02_dwh_scd.md`](docs/02_dwh_scd.md) · [`03_orchestration_cdc.md`](docs/03_orchestration_cdc.md) · [`04_recon_api.md`](docs/04_recon_api.md) · [`05_devops_bench.md`](docs/05_devops_bench.md)

</div>

<br>

---
<p align="center"><sub>✦ &nbsp; ✦ &nbsp; ✦</sub></p>

---

<br>

<div dir="ltr" id="english-version">

# Retail Financial Data Warehouse & Analytics Pipeline

An end-to-end, containerized Data Engineering platform for multi-channel retail sales (**8 physical POS stores `S01..S08` + 1 Online channel `WEB`**). Built to guarantee exact minor-unit financial reconciliation (`BIGINT`), historical customer tracking via **SCD Type 2**, idempotent batch orchestration in **Apache Airflow**, **PostgreSQL Logical Decoding (CDC)**, and **FastAPI** analytics.

## 1. Architecture & Data Flow

```text
Raw Files (CSV.gz / JSONL.gz + MANIFEST.json SHA-256)
   │
   ▼
[ raw.* ]   Immutable landing zone (all TEXT columns, UPDATE forbidden via trigger)
   │
   ▼
[ stg.* ]   Validation & quarantine (VALID / DUPLICATE / REJECTED + reject_reason)
   │
   ▼
[ oltp.* ]  Normalized 3NF operational model (PK/FK/CHECK + customer_segment_history)
   │
   ▼
[ dwh.* ]   Dimensional Star Schema (fact_sales, fact_returns, dim_customer SCD Type 2)
   │
   ▼
[ mart.* ]  Pre-aggregated analytical marts (1021.98 ms → ~1.54 ms on 1M-row standard)
   │
   ▼
[ FastAPI & Dashboard ]  Read-only API (retail_ro) + offline 3-chart BI dashboard
```

- **Orchestration:** Apache Airflow `2.10.5` (`LocalExecutor`) runs Batches `01 → 02 → 03` sequentially (`ingest → validate → transform → reconcile`) with retries, backfill recovery, and `ops.*` observability.
- **Isolated Databases:** `retail_dev` (10k rows), `retail_standard` (1M rows), `retail_fixture` (quality fixture), `retail_lab` (CDC lab), and `airflow` (Airflow metadata) — never mixed.
- **Pinned Stack:** PostgreSQL `16.6` (UTC, `wal_level=logical`), Python `3.11`, `psycopg 3.2.3` (explicit SQL, no ORM), FastAPI `0.115.6`, Uvicorn `0.32.1`, Pytest `8.3.4`, Ruff `0.8.4`.

---

## 2. Quick Start

### Prerequisites & Python Environment
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pip install -e .
cp .env.example .env   # Fill local passwords (never commit .env)
```

### Generate or Verify Datasets (Never Committed to Git)
```bash
python tools/generate.py retail --rows 10000   --seed 42 --out data/dev
python tools/generate.py retail --rows 1000000 --seed 42 --out data/standard
python tools/verify_integrity.py data/dev
python tools/verify_integrity.py data/standard
```

### Start Services & Run Pipeline
```bash
make up                       # Start Postgres 16.6 on 127.0.0.1:5432
make test                     # Run unit & integration tests
make run DATASET=dev          # Full 3-batch pipeline on dev (or DATASET=standard)
make airflow-up               # Start Airflow UI at [http://127.0.0.1:8080](http://127.0.0.1:8080)
docker compose --profile api up -d --build api   # Start API at [http://127.0.0.1:8000/dashboard](http://127.0.0.1:8000/dashboard)
```

---

## 3. Key Endpoints & Operational Commands

| Command / Endpoint | Purpose |
| :--- | :--- |
| `GET /health` | Service health, DB check & `last_success` from `ops.v_last_success` |
| `GET /api/v1/kpi/{summary,by-category,timeseries,return-rate}` | Parameterized KPIs (`BIGINT` minor units, `retail_ro` role) |
| `GET /dashboard` | Offline interactive 3-chart BI dashboard |
| `make lint` / `make hygiene` | Ruff lint check & repo hygiene guard (blocks `.env`, data, >5 MB files) |
| `make ports` / `make linux-error` | Proof of `127.0.0.1`-only DB binding & Linux connection/permission diagnostics |
| `make k8s` | Local Kubernetes (`kind`) deployment of Postgres + API (`docs/evidence/k8s/`) |
| `BENCH_COMPARE_DS=standard make bench` | Fixed-resource benchmarks (`dev` ×3, `standard` ×3, `work_mem=64MB` ×3) |
| `psql -U retail_etl -d retail_dev -v line_id="'L000002534'" -f scripts/trace_record.sql` | End-to-end record trace from `raw` → `KPI` |

---

## 4. Acceptance Tests & Documentation

All 7 Acceptance Tests (`AT-1` through `AT-7`) are verified on both `dev` (10k) and `standard` (1M) with real outputs under `docs/evidence/`:

- **Master Technical Report:** [`docs/REPORT.md`](docs/REPORT.md)
- **Defense Plan:** [`docs/DEFENSE.md`](docs/DEFENSE.md)
- **Module Docs:** [`01_ingest_oltp.md`](docs/01_ingest_oltp.md) · [`02_dwh_scd.md`](docs/02_dwh_scd.md) · [`03_orchestration_cdc.md`](docs/03_orchestration_cdc.md) · [`04_recon_api.md`](docs/04_recon_api.md) · [`05_devops_bench.md`](docs/05_devops_bench.md)

</div>

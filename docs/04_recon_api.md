# 04 — Reconciliation, Mart & Read-Only KPI API

P4 deliverables: independent reconciliation (#21), mart layer with measured
optimization (#22), read-only KPI API (#23), dashboard (#24).

## 1. Independent reconciliation (#21)

`sql/recon/01_compare.sql` recomputes every metric from `raw.*` and compares it
against `dwh.*` — never `stg.*` or `oltp.*`, so a transform bug cannot hide.

Levels: `TOTAL`, `CHANNEL` (POS/ONLINE), `BATCH`.
Metrics: `sales_lines`, `sales_units`, `sales_revenue_minor`, `sales_cost_minor`,
`returns_count`, `returns_units`, `refund_minor`, `returned_cost_minor`.
All money compared as BIGINT minor units — no floating point.

Run it with:

    python -m retail.recon --batch 1

Dev batch 1: 40 checks, 0 mismatches, total_abs_diff_minor = 0. The runner
exits non-zero on any diff != 0, so CI fails on the first discrepancy.

Standard dataset (1,000,000 sales lines), batch 3:

    DATASET=standard python -m retail.recon run --batch 3
    # status=SUCCESS, checks=72, mismatches=0, total_abs_diff_minor=0

Totals: sales_line_count=1,000,000, sales_units=2,498,759,
sales_after_discount_minor=43,330,590,850, returns_count=56,905,
total_raw_minor=74,287,121,594. Evidence:
`docs/evidence/recon/recon_standard_batch3.txt`.

`sql/recon/02_last_success.sql` exposes `ops.v_last_success` (per stage:
last_success_at, last_failure_at, success_runs, failed_runs); the API health
check reads it.

## 2. Mart layer and optimization (#22)

`sql/40_mart.sql` defines four materialized views:

| View | Grain |
|---|---|
| mart.mv_daily_sales | (sale_date, channel, region, category) |
| mart.mv_store_performance | (store_id) |
| mart.mv_product_performance | (product_id) |
| mart.mv_returns_summary | (return_date, channel, category) |

Each has a unique index so REFRESH ... CONCURRENTLY is possible; the refresher
falls back to a plain refresh when a view is still unpopulated.

    python -m retail.mart init
    python -m retail.mart refresh

Measured on the standard dataset (1,000,000 fact rows -> 1,200 mart rows),
`docs/evidence/optimization/explain_before_after.txt`:

| Plan | Exec | Buffers | Planning |
|---|---|---|---|
| direct dwh.fact_sales aggregation | 1021.982 ms | 17,258 | 8.834 ms |
| mart.mv_daily_sales | 1.713 ms | 19 | 1.122 ms |

About 597x faster and ~908x fewer shared buffers. (On the dev dataset the same
comparison was 6.831 ms -> 0.473 ms, ~14.4x.)

## 3. Read-only KPI API (#23)

`src/retail/api/main.py` — FastAPI served exclusively through `retail_ro`
(connect(ds, readonly=True)); the service cannot write to the warehouse.

    python -m uvicorn retail.api.main:app --host 127.0.0.1 --port 8000

| Endpoint | Source |
|---|---|
| GET /health | ops.v_last_success |
| GET /api/v1/kpi/summary | mart.mv_daily_sales |
| GET /api/v1/kpi/daily | mart.mv_daily_sales |
| GET /api/v1/kpi/stores | mart.mv_store_performance |
| GET /api/v1/kpi/products | mart.mv_product_performance |
| GET /api/v1/kpi/returns | mart.mv_returns_summary |
| GET /api/v1/kpi/recon | ops.reconciliation_result |
| GET /dashboard | HTML + Chart.js (5 charts) |

Money fields are BIGINT minor units (*_minor); the dashboard divides by 100
only at render time. `sql/recon/03_grants.sql` grants USAGE on mart/ops and
SELECT on the views to `retail_ro`.

## 4. Dashboard (#24)

`/dashboard` is a single self-contained HTML page (no Jinja2 — not a project
dependency) with five charts: revenue by day, revenue by channel (doughnut),
top 10 stores, top 10 products, refunds by day; plus KPI tiles for revenue,
cost, margin, margin % and units.

## 5. Tests

| Suite | Proves |
|---|---|
| tests/recon/ | raw-vs-dwh diff is zero at TOTAL/CHANNEL/BATCH |
| tests/api/ | endpoints, filters, validation, chart count, API connects as retail_ro |

    docker compose --profile test run --rm test
    # 209 passed, 5 skipped

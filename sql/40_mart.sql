-- sql/40_mart.sql
-- Serving layer (mart.*): pre-aggregated materialized views over dwh.*
-- All monetary values stay BIGINT in minor currency units.
-- Refresh with: python -m retail.mart refresh

CREATE SCHEMA IF NOT EXISTS mart;

-- 1) Daily sales by channel / region / category
DROP MATERIALIZED VIEW IF EXISTS mart.mv_daily_sales CASCADE;
CREATE MATERIALIZED VIEW mart.mv_daily_sales AS
SELECT
    d.full_date                        AS sale_date,
    d.year,
    d.month,
    d.iso_week,
    s.channel,
    s.region,
    p.category,
    COUNT(*)::bigint                   AS line_count,
    SUM(f.quantity)::bigint            AS units,
    SUM(f.sales_after_discount_minor)::bigint AS revenue_minor,
    SUM(f.sales_cost_minor)::bigint    AS cost_minor,
    SUM(f.sales_after_discount_minor - f.sales_cost_minor)::bigint AS margin_minor
FROM dwh.fact_sales AS f
JOIN dwh.dim_date    AS d ON d.date_key   = f.order_date_key
JOIN dwh.dim_store   AS s ON s.store_sk   = f.store_sk
JOIN dwh.dim_product AS p ON p.product_sk = f.product_sk
GROUP BY d.full_date, d.year, d.month, d.iso_week, s.channel, s.region, p.category
WITH NO DATA;

CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_daily_sales
    ON mart.mv_daily_sales (sale_date, channel, region, category);
CREATE INDEX IF NOT EXISTS ix_mv_daily_sales_month
    ON mart.mv_daily_sales (year, month);

-- 2) Store performance
DROP MATERIALIZED VIEW IF EXISTS mart.mv_store_performance CASCADE;
CREATE MATERIALIZED VIEW mart.mv_store_performance AS
SELECT
    s.store_id,
    s.channel,
    s.region,
    COUNT(*)::bigint                            AS line_count,
    SUM(f.quantity)::bigint                     AS units,
    SUM(f.sales_after_discount_minor)::bigint   AS revenue_minor,
    SUM(f.sales_cost_minor)::bigint             AS cost_minor,
    SUM(f.sales_after_discount_minor - f.sales_cost_minor)::bigint AS margin_minor,
    ROUND(
        CASE WHEN SUM(f.sales_after_discount_minor) > 0
             THEN 100.0 * SUM(f.sales_after_discount_minor - f.sales_cost_minor)
                        / SUM(f.sales_after_discount_minor)
             ELSE 0 END, 2)                     AS margin_pct
FROM dwh.fact_sales AS f
JOIN dwh.dim_store AS s ON s.store_sk = f.store_sk
GROUP BY s.store_id, s.channel, s.region
WITH NO DATA;

CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_store_performance
    ON mart.mv_store_performance (store_id);

-- 3) Product performance
DROP MATERIALIZED VIEW IF EXISTS mart.mv_product_performance CASCADE;
CREATE MATERIALIZED VIEW mart.mv_product_performance AS
SELECT
    p.product_id,
    p.product_name,
    p.category,
    COUNT(*)::bigint                            AS line_count,
    SUM(f.quantity)::bigint                     AS units,
    SUM(f.sales_after_discount_minor)::bigint   AS revenue_minor,
    SUM(f.sales_cost_minor)::bigint             AS cost_minor,
    SUM(f.sales_after_discount_minor - f.sales_cost_minor)::bigint AS margin_minor
FROM dwh.fact_sales AS f
JOIN dwh.dim_product AS p ON p.product_sk = f.product_sk
GROUP BY p.product_id, p.product_name, p.category
WITH NO DATA;

CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_product_performance
    ON mart.mv_product_performance (product_id);
CREATE INDEX IF NOT EXISTS ix_mv_product_performance_category
    ON mart.mv_product_performance (category);

-- 4) Returns summary by date / channel / category
DROP MATERIALIZED VIEW IF EXISTS mart.mv_returns_summary CASCADE;
CREATE MATERIALIZED VIEW mart.mv_returns_summary AS
SELECT
    d.full_date                        AS return_date,
    d.year,
    d.month,
    s.channel,
    p.category,
    COUNT(*)::bigint                   AS return_count,
    SUM(r.return_quantity)::bigint     AS return_units,
    SUM(r.refund_minor)::bigint        AS refund_minor,
    SUM(r.returned_cost_minor)::bigint AS returned_cost_minor
FROM dwh.fact_returns AS r
JOIN dwh.dim_date    AS d ON d.date_key   = r.return_date_key
JOIN dwh.dim_store   AS s ON s.store_sk   = r.store_sk
JOIN dwh.dim_product AS p ON p.product_sk = r.product_sk
GROUP BY d.full_date, d.year, d.month, s.channel, p.category
WITH NO DATA;

CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_returns_summary
    ON mart.mv_returns_summary (return_date, channel, category);

-- scripts/snapshot_kpis.sql
-- Deterministic KPI snapshot of the DWH layer (AT-3, AT-6, Backup/Restore).
-- Returns exactly four columns: (level, value, metric, num)
-- Output is fully ordered => byte-identical across runs and after restore.
-- No timestamps, no random ordering, no LIMIT.

SELECT * FROM (
    SELECT 'TABLE'::text AS level, 'dim_date'::text AS value,
           'row_count'::text AS metric, COUNT(*)::bigint AS num
    FROM dwh.dim_date
    UNION ALL
    SELECT 'TABLE', 'dim_store', 'row_count', COUNT(*)::bigint FROM dwh.dim_store
    UNION ALL
    SELECT 'TABLE', 'dim_product', 'row_count', COUNT(*)::bigint FROM dwh.dim_product
    UNION ALL
    SELECT 'TABLE', 'dim_customer', 'row_count', COUNT(*)::bigint FROM dwh.dim_customer
    UNION ALL
    SELECT 'TABLE', 'fact_sales', 'row_count', COUNT(*)::bigint FROM dwh.fact_sales
    UNION ALL
    SELECT 'TABLE', 'fact_returns', 'row_count', COUNT(*)::bigint FROM dwh.fact_returns

    UNION ALL
    SELECT 'KPI', 'sales', 'line_count', COUNT(*)::bigint FROM dwh.fact_sales
    UNION ALL
    SELECT 'KPI', 'sales', 'units', COALESCE(SUM(quantity), 0)::bigint FROM dwh.fact_sales
    UNION ALL
    SELECT 'KPI', 'sales', 'sales_after_discount_minor',
           COALESCE(SUM(sales_after_discount_minor), 0)::bigint FROM dwh.fact_sales
    UNION ALL
    SELECT 'KPI', 'sales', 'sales_cost_minor',
           COALESCE(SUM(sales_cost_minor), 0)::bigint FROM dwh.fact_sales
    UNION ALL
    SELECT 'KPI', 'sales', 'distinct_orders', COUNT(DISTINCT order_id)::bigint FROM dwh.fact_sales
    UNION ALL
    SELECT 'KPI', 'sales', 'distinct_customers', COUNT(DISTINCT customer_sk)::bigint FROM dwh.fact_sales

    UNION ALL
    SELECT 'KPI', 'returns', 'return_count', COUNT(*)::bigint FROM dwh.fact_returns
    UNION ALL
    SELECT 'KPI', 'returns', 'return_units',
           COALESCE(SUM(return_quantity), 0)::bigint FROM dwh.fact_returns
    UNION ALL
    SELECT 'KPI', 'returns', 'refund_minor',
           COALESCE(SUM(refund_minor), 0)::bigint FROM dwh.fact_returns
    UNION ALL
    SELECT 'KPI', 'returns', 'returned_cost_minor',
           COALESCE(SUM(returned_cost_minor), 0)::bigint FROM dwh.fact_returns

    UNION ALL
    SELECT 'BATCH', 'sales_batch_' || batch_id::text, 'line_count', COUNT(*)::bigint
    FROM dwh.fact_sales GROUP BY batch_id
    UNION ALL
    SELECT 'BATCH', 'sales_batch_' || batch_id::text, 'sales_after_discount_minor',
           COALESCE(SUM(sales_after_discount_minor), 0)::bigint
    FROM dwh.fact_sales GROUP BY batch_id
    UNION ALL
    SELECT 'BATCH', 'returns_batch_' || return_batch_id::text, 'return_count', COUNT(*)::bigint
    FROM dwh.fact_returns GROUP BY return_batch_id
    UNION ALL
    SELECT 'BATCH', 'returns_batch_' || return_batch_id::text, 'refund_minor',
           COALESCE(SUM(refund_minor), 0)::bigint
    FROM dwh.fact_returns GROUP BY return_batch_id
) AS snap
ORDER BY level, value, metric;

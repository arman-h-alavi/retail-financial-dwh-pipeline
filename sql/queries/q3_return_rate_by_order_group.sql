-- =============================================================================
-- q3_return_rate_by_order_group.sql
-- Cohort return rate by (sale_batch_id, channel, category).
-- Rule: Numerator = all units returned from orders in that cohort through the
-- end of the dataset (attributed by sale_batch_id, NOT return_batch_id).
-- Denominator = total units sold in that cohort. Both are included in output.
-- =============================================================================

WITH cohort_sales AS (
    SELECT
        fs.batch_id                                AS sale_batch_id,
        ds.channel,
        dp.category,
        COUNT(DISTINCT fs.order_id)                AS order_count,
        SUM(fs.quantity)::BIGINT                   AS sold_units
    FROM dwh.fact_sales AS fs
    JOIN dwh.dim_store AS ds   ON ds.store_sk = fs.store_sk
    JOIN dwh.dim_product AS dp ON dp.product_sk = fs.product_sk
    GROUP BY fs.batch_id, ds.channel, dp.category
),
cohort_returns AS (
    SELECT
        fr.sale_batch_id,
        ds.channel,
        dp.category,
        SUM(fr.return_quantity)::BIGINT            AS returned_units
    FROM dwh.fact_returns AS fr
    JOIN dwh.dim_store AS ds   ON ds.store_sk = fr.store_sk
    JOIN dwh.dim_product AS dp ON dp.product_sk = fr.product_sk
    GROUP BY fr.sale_batch_id, ds.channel, dp.category
)
SELECT
    s.sale_batch_id,
    s.channel,
    s.category,
    s.order_count,
    COALESCE(r.returned_units, 0)::BIGINT          AS returned_units,
    s.sold_units,
    ROUND(
        COALESCE(r.returned_units, 0)::NUMERIC / NULLIF(s.sold_units, 0),
        6
    )                                              AS return_rate
FROM cohort_sales AS s
LEFT JOIN cohort_returns AS r
  ON r.sale_batch_id = s.sale_batch_id
 AND r.channel       = s.channel
 AND r.category      = s.category
ORDER BY s.sale_batch_id, s.channel, s.category;

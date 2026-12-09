-- =============================================================================
-- q4_sales_by_customer_version.sql
-- Part 1: Periodic sales & returns by (batch_id, customer segment at order time).
--         Sales attributed to order batch; returns attributed to return batch,
--         using the original sale's customer_sk (SCD2 version).
-- Part 2: Verification for the 500 changed customers (those with > 1 version in
--         dwh.dim_customer): sales before 2025-01-21 stay under old segment,
--         sales >= 2025-01-21 map to VIP, and Batch 2 returns of Batch 1 sales
--         remain under the old segment.
-- =============================================================================

-- Part 1: All Customers — Periodic KPIs by Customer Segment Version
WITH sales AS (
    SELECT
        fs.batch_id,
        dc.segment,
        COUNT(DISTINCT fs.order_id)                AS order_count,
        COUNT(DISTINCT dc.customer_id)             AS customer_count,
        SUM(fs.sales_after_discount_minor)::BIGINT AS sales_after_discount_minor,
        SUM(fs.sales_cost_minor)::BIGINT           AS sales_cost_minor
    FROM dwh.fact_sales AS fs
    JOIN dwh.dim_customer AS dc ON dc.customer_sk = fs.customer_sk
    GROUP BY fs.batch_id, dc.segment
),
returns AS (
    SELECT
        fr.return_batch_id                         AS batch_id,
        dc.segment,
        COUNT(*)::BIGINT                           AS return_count,
        SUM(fr.refund_minor)::BIGINT               AS refund_minor,
        SUM(fr.returned_cost_minor)::BIGINT        AS returned_cost_minor
    FROM dwh.fact_returns AS fr
    JOIN dwh.dim_customer AS dc ON dc.customer_sk = fr.customer_sk
    GROUP BY fr.return_batch_id, dc.segment
)
SELECT
    COALESCE(s.batch_id, r.batch_id)                                            AS batch_id,
    COALESCE(s.segment, r.segment)                                              AS segment,
    COALESCE(s.order_count, 0)::BIGINT                                          AS order_count,
    COALESCE(s.customer_count, 0)::BIGINT                                       AS customer_count,
    COALESCE(s.sales_after_discount_minor, 0)::BIGINT                           AS sales_after_discount_minor,
    COALESCE(r.return_count, 0)::BIGINT                                         AS return_count,
    COALESCE(r.refund_minor, 0)::BIGINT                                         AS refund_minor,
    (
        COALESCE(s.sales_after_discount_minor, 0) - COALESCE(r.refund_minor, 0)
    )::BIGINT                                                                   AS net_sales_minor,
    (
        (COALESCE(s.sales_after_discount_minor, 0) - COALESCE(r.refund_minor, 0))
        - (COALESCE(s.sales_cost_minor, 0) - COALESCE(r.returned_cost_minor, 0))
    )::BIGINT                                                                   AS gross_profit_minor
FROM sales AS s
FULL OUTER JOIN returns AS r
  ON r.batch_id = s.batch_id
 AND r.segment  = s.segment
ORDER BY batch_id, segment;

-- Part 2: Changed Customers Only (>1 SCD2 Version) — Boundary & Cross-Batch Proof
WITH changed_customers AS (
    SELECT customer_id
    FROM dwh.dim_customer
    GROUP BY customer_id
    HAVING COUNT(*) > 1
)
SELECT
    CASE
        WHEN fs.order_ts < TIMESTAMPTZ '2025-01-21T00:00:00Z'
            THEN '1_BEFORE_2025-01-21'
        ELSE '2_ON_OR_AFTER_2025-01-21'
    END                                            AS period_bucket,
    dc.segment                                     AS mapped_segment,
    COUNT(*)::BIGINT                               AS line_count,
    SUM(fs.sales_after_discount_minor)::BIGINT     AS sales_after_discount_minor
FROM dwh.fact_sales AS fs
JOIN dwh.dim_customer AS dc ON dc.customer_sk = fs.customer_sk
JOIN changed_customers AS cc ON cc.customer_id = dc.customer_id
GROUP BY period_bucket, dc.segment
ORDER BY period_bucket, dc.segment;

-- Part 3: Cross-Batch Returns (Sale Batch 1 -> Return Batch 2) for Changed Customers
WITH changed_customers AS (
    SELECT customer_id
    FROM dwh.dim_customer
    GROUP BY customer_id
    HAVING COUNT(*) > 1
)
SELECT
    fr.sale_batch_id,
    fr.return_batch_id,
    dc.segment                                     AS return_mapped_segment,
    dc.is_current                                  AS is_current_version,
    COUNT(*)::BIGINT                               AS return_count,
    SUM(fr.refund_minor)::BIGINT                   AS refund_minor
FROM dwh.fact_returns AS fr
JOIN dwh.dim_customer AS dc ON dc.customer_sk = fr.customer_sk
JOIN changed_customers AS cc ON cc.customer_id = dc.customer_id
WHERE fr.sale_batch_id = 1
  AND fr.return_batch_id = 2
GROUP BY fr.sale_batch_id, fr.return_batch_id, dc.segment, dc.is_current
ORDER BY dc.segment;

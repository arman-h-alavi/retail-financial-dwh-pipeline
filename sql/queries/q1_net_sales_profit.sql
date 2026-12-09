-- =============================================================================
-- q1_net_sales_profit.sql
-- Net sales and gross profit broken down by (1) Channel and (2) Product Category.
-- Rules: BIGINT minor units; COUNT(DISTINCT) for orders/customers; sales &
-- returns aggregated in separate CTEs to prevent join fan-out.
-- =============================================================================

-- Part 1: By Channel (POS vs ONLINE)
WITH sales AS (
    SELECT
        ds.channel,
        COUNT(DISTINCT fs.order_id)               AS order_count,
        COUNT(DISTINCT dc.customer_id)            AS customer_count,
        SUM(fs.quantity)::BIGINT                  AS units_sold,
        SUM(fs.sales_after_discount_minor)::BIGINT AS sales_after_discount_minor,
        SUM(fs.sales_cost_minor)::BIGINT          AS sales_cost_minor
    FROM dwh.fact_sales AS fs
    JOIN dwh.dim_store AS ds    ON ds.store_sk = fs.store_sk
    JOIN dwh.dim_customer AS dc ON dc.customer_sk = fs.customer_sk
    GROUP BY ds.channel
),
returns AS (
    SELECT
        ds.channel,
        COUNT(*)::BIGINT                          AS return_count,
        SUM(fr.return_quantity)::BIGINT           AS returned_units,
        SUM(fr.refund_minor)::BIGINT              AS refund_minor,
        SUM(fr.returned_cost_minor)::BIGINT       AS returned_cost_minor
    FROM dwh.fact_returns AS fr
    JOIN dwh.dim_store AS ds ON ds.store_sk = fr.store_sk
    GROUP BY ds.channel
)
SELECT
    s.channel,
    s.order_count,
    s.customer_count,
    s.units_sold,
    COALESCE(r.returned_units, 0)::BIGINT                                    AS returned_units,
    s.sales_after_discount_minor,
    COALESCE(r.refund_minor, 0)::BIGINT                                      AS refund_minor,
    (s.sales_after_discount_minor - COALESCE(r.refund_minor, 0))::BIGINT     AS net_sales_minor,
    (s.sales_cost_minor - COALESCE(r.returned_cost_minor, 0))::BIGINT        AS net_cost_minor,
    (
        (s.sales_after_discount_minor - COALESCE(r.refund_minor, 0))
        - (s.sales_cost_minor - COALESCE(r.returned_cost_minor, 0))
    )::BIGINT                                                                AS gross_profit_minor
FROM sales AS s
LEFT JOIN returns AS r ON r.channel = s.channel
ORDER BY s.channel;

-- Part 2: By Product Category
WITH sales AS (
    SELECT
        dp.category,
        COUNT(DISTINCT fs.order_id)               AS order_count,
        COUNT(DISTINCT dc.customer_id)            AS customer_count,
        SUM(fs.quantity)::BIGINT                  AS units_sold,
        SUM(fs.sales_after_discount_minor)::BIGINT AS sales_after_discount_minor,
        SUM(fs.sales_cost_minor)::BIGINT          AS sales_cost_minor
    FROM dwh.fact_sales AS fs
    JOIN dwh.dim_product AS dp  ON dp.product_sk = fs.product_sk
    JOIN dwh.dim_customer AS dc ON dc.customer_sk = fs.customer_sk
    GROUP BY dp.category
),
returns AS (
    SELECT
        dp.category,
        COUNT(*)::BIGINT                          AS return_count,
        SUM(fr.return_quantity)::BIGINT           AS returned_units,
        SUM(fr.refund_minor)::BIGINT              AS refund_minor,
        SUM(fr.returned_cost_minor)::BIGINT       AS returned_cost_minor
    FROM dwh.fact_returns AS fr
    JOIN dwh.dim_product AS dp ON dp.product_sk = fr.product_sk
    GROUP BY dp.category
)
SELECT
    s.category,
    s.order_count,
    s.customer_count,
    s.units_sold,
    COALESCE(r.returned_units, 0)::BIGINT                                    AS returned_units,
    s.sales_after_discount_minor,
    COALESCE(r.refund_minor, 0)::BIGINT                                      AS refund_minor,
    (s.sales_after_discount_minor - COALESCE(r.refund_minor, 0))::BIGINT     AS net_sales_minor,
    (s.sales_cost_minor - COALESCE(r.returned_cost_minor, 0))::BIGINT        AS net_cost_minor,
    (
        (s.sales_after_discount_minor - COALESCE(r.refund_minor, 0))
        - (s.sales_cost_minor - COALESCE(r.returned_cost_minor, 0))
    )::BIGINT                                                                AS gross_profit_minor
FROM sales AS s
LEFT JOIN returns AS r ON r.category = s.category
ORDER BY gross_profit_minor DESC, s.category;

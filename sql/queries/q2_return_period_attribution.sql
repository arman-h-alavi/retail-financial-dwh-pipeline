-- =============================================================================
-- q2_return_period_attribution.sql
-- Part 1: Matrix of sale_batch_id x return_batch_id showing same-batch vs
--         cross-batch returns (count, units, refund_minor, returned_cost_minor).
-- Part 2: Side-by-side comparison of Return-Period reporting (contract default:
--         returns booked in return_batch_id) vs Sale-Period reporting (returns
--         booked back to sale_batch_id).
-- =============================================================================

-- Part 1: sale_batch_id x return_batch_id Matrix
SELECT
    fr.sale_batch_id,
    fr.return_batch_id,
    (fr.sale_batch_id <> fr.return_batch_id) AS is_cross_batch,
    COUNT(*)::BIGINT                         AS return_count,
    SUM(fr.return_quantity)::BIGINT          AS returned_units,
    SUM(fr.refund_minor)::BIGINT             AS refund_minor,
    SUM(fr.returned_cost_minor)::BIGINT      AS returned_cost_minor
FROM dwh.fact_returns AS fr
GROUP BY fr.sale_batch_id, fr.return_batch_id
ORDER BY fr.sale_batch_id, fr.return_batch_id;

-- Part 2: Sale-Period Report vs Return-Period Report Side by Side
WITH batches AS (
    SELECT batch_id FROM ops.batch ORDER BY batch_id
),
sales_by_batch AS (
    SELECT
        batch_id,
        SUM(sales_after_discount_minor)::BIGINT AS sales_after_discount_minor,
        SUM(sales_cost_minor)::BIGINT           AS sales_cost_minor
    FROM dwh.fact_sales
    GROUP BY batch_id
),
ret_by_return_period AS (
    SELECT
        return_batch_id                         AS batch_id,
        SUM(refund_minor)::BIGINT               AS refund_minor,
        SUM(returned_cost_minor)::BIGINT        AS returned_cost_minor
    FROM dwh.fact_returns
    GROUP BY return_batch_id
),
ret_by_sale_period AS (
    SELECT
        sale_batch_id                           AS batch_id,
        SUM(refund_minor)::BIGINT               AS refund_minor,
        SUM(returned_cost_minor)::BIGINT        AS returned_cost_minor
    FROM dwh.fact_returns
    GROUP BY sale_batch_id
)
SELECT
    b.batch_id,
    COALESCE(s.sales_after_discount_minor, 0)::BIGINT AS sales_after_discount_minor,
    COALESCE(rr.refund_minor, 0)::BIGINT              AS refund_return_period_minor,
    (
        COALESCE(s.sales_after_discount_minor, 0) - COALESCE(rr.refund_minor, 0)
    )::BIGINT                                         AS net_sales_return_period_minor,
    COALESCE(rs.refund_minor, 0)::BIGINT              AS refund_sale_period_minor,
    (
        COALESCE(s.sales_after_discount_minor, 0) - COALESCE(rs.refund_minor, 0)
    )::BIGINT                                         AS net_sales_sale_period_minor,
    (
        COALESCE(rr.refund_minor, 0) - COALESCE(rs.refund_minor, 0)
    )::BIGINT                                         AS refund_timing_diff_minor
FROM batches AS b
LEFT JOIN sales_by_batch       AS s  ON s.batch_id  = b.batch_id
LEFT JOIN ret_by_return_period AS rr ON rr.batch_id = b.batch_id
LEFT JOIN ret_by_sale_period   AS rs ON rs.batch_id = b.batch_id
ORDER BY b.batch_id;

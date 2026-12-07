-- =============================================================================
-- scripts/trace_record.sql
-- End-to-end record lineage trace: Raw -> Staging -> OLTP -> DWH -> KPI
-- Owner: Person 2 (DWH & SCD Type 2)
-- Usage:
--   psql -U retail_etl -d retail_dev -v line_id='L000002534' -f scripts/trace_record.sql
-- Default line_id if omitted: L000002534 (cross-batch return R000000155, C0000327)
-- =============================================================================

\set ON_ERROR_STOP on

\if :{?line_id}
\else
\set line_id 'L000002534'
\endif

\echo '========================================================================='
\echo 'RECORD LINEAGE TRACE FOR line_id =' :line_id
\echo '========================================================================='

\echo ''
\echo '--- [1/6] RAW LAYER (raw.pos_sales / raw.online_sales / raw.returns) ---'
SELECT
    'POS' AS channel,
    batch_id,
    source_file,
    row_num,
    line_id,
    order_id,
    order_ts,
    customer_id,
    product_id,
    store_id,
    quantity,
    unit_price_minor,
    unit_discount_minor,
    unit_cost_minor
FROM raw.pos_sales
WHERE line_id = :'line_id'
UNION ALL
SELECT
    'ONLINE' AS channel,
    batch_id,
    source_file,
    row_num,
    raw_line::jsonb ->> 'line_id'             AS line_id,
    raw_line::jsonb ->> 'order_id'            AS order_id,
    raw_line::jsonb ->> 'order_ts'            AS order_ts,
    raw_line::jsonb ->> 'customer_id'         AS customer_id,
    raw_line::jsonb ->> 'product_id'          AS product_id,
    raw_line::jsonb ->> 'store_id'            AS store_id,
    raw_line::jsonb ->> 'quantity'            AS quantity,
    raw_line::jsonb ->> 'unit_price_minor'    AS unit_price_minor,
    raw_line::jsonb ->> 'unit_discount_minor' AS unit_discount_minor,
    raw_line::jsonb ->> 'unit_cost_minor'     AS unit_cost_minor
FROM raw.online_sales
WHERE raw_line::jsonb ->> 'line_id' = :'line_id';

SELECT
    batch_id,
    source_file,
    row_num,
    return_id,
    line_id,
    return_ts,
    quantity
FROM raw.returns
WHERE line_id = :'line_id'
ORDER BY return_id;

\echo ''
\echo '--- [2/6] STAGING LAYER (stg.sales_line / stg.return_item) ---'
SELECT
    batch_id,
    channel,
    source_file,
    row_num,
    line_id,
    order_id,
    order_ts,
    customer_id,
    status,
    reject_reason
FROM stg.sales_line
WHERE line_id = :'line_id'
ORDER BY batch_id, source_file, row_num;

SELECT
    batch_id,
    source_file,
    row_num,
    return_id,
    line_id,
    return_ts,
    quantity,
    status,
    reject_reason
FROM stg.return_item
WHERE line_id = :'line_id'
ORDER BY return_id;

\echo ''
\echo '--- [3/6] OLTP LAYER (order_line, sales_order, return_item, segment history) ---'
SELECT
    l.line_id,
    l.order_id,
    o.order_ts,
    o.customer_id,
    c.segment AS current_oltp_segment,
    o.store_id,
    l.product_id,
    l.quantity,
    l.unit_price_minor,
    l.unit_discount_minor,
    l.unit_cost_minor,
    l.batch_id
FROM oltp.order_line AS l
JOIN oltp.sales_order AS o ON o.order_id = l.order_id
JOIN oltp.customer    AS c ON c.customer_id = o.customer_id
WHERE l.line_id = :'line_id';

SELECT
    h.customer_id,
    h.segment,
    h.effective_ts,
    h.source
FROM oltp.customer_segment_history AS h
JOIN oltp.sales_order AS o ON o.customer_id = h.customer_id
JOIN oltp.order_line  AS l ON l.order_id = o.order_id
WHERE l.line_id = :'line_id'
ORDER BY h.effective_ts;

SELECT
    return_id,
    line_id,
    return_ts,
    quantity,
    batch_id
FROM oltp.return_item
WHERE line_id = :'line_id'
ORDER BY return_id;

\echo ''
\echo '--- [4/6] DWH FACT_SALES + SCD TYPE 2 CUSTOMER VERSION ---'
SELECT
    fs.line_id,
    fs.order_id,
    fs.order_ts,
    fs.order_date_key,
    fs.batch_id,
    ds.store_id,
    ds.channel,
    dp.product_id,
    dp.category,
    fs.customer_sk,
    dc.customer_id,
    dc.segment    AS mapped_segment_at_order,
    dc.valid_from,
    dc.valid_to,
    dc.is_current,
    fs.quantity,
    fs.sales_after_discount_minor,
    fs.sales_cost_minor
FROM dwh.fact_sales   AS fs
JOIN dwh.dim_customer AS dc ON dc.customer_sk = fs.customer_sk
JOIN dwh.dim_store    AS ds ON ds.store_sk    = fs.store_sk
JOIN dwh.dim_product  AS dp ON dp.product_sk  = fs.product_sk
WHERE fs.line_id = :'line_id';

\echo ''
\echo '--- [5/6] DWH FACT_RETURNS (attributed to original sale customer_sk) ---'
SELECT
    fr.return_id,
    fr.line_id,
    fr.return_ts,
    fr.return_date_key,
    fr.return_batch_id,
    fr.sale_date_key,
    fr.sale_batch_id,
    fr.customer_sk,
    dc.segment    AS return_mapped_segment,
    dc.valid_from,
    dc.valid_to,
    dc.is_current,
    fr.return_quantity,
    fr.refund_minor,
    fr.returned_cost_minor
FROM dwh.fact_returns AS fr
JOIN dwh.dim_customer AS dc ON dc.customer_sk = fr.customer_sk
WHERE fr.line_id = :'line_id'
ORDER BY fr.return_id;

\echo ''
\echo '--- [6/6] KPI CONTRIBUTION (net_sales_minor & gross_profit_minor) ---'
WITH ret AS (
    SELECT
        line_id,
        COALESCE(SUM(return_quantity), 0)::BIGINT     AS returned_units,
        COALESCE(SUM(refund_minor), 0)::BIGINT        AS refund_minor,
        COALESCE(SUM(returned_cost_minor), 0)::BIGINT AS returned_cost_minor
    FROM dwh.fact_returns
    WHERE line_id = :'line_id'
    GROUP BY line_id
)
SELECT
    fs.line_id,
    fs.quantity                                                           AS sold_units,
    COALESCE(r.returned_units, 0)::BIGINT                                 AS returned_units,
    fs.sales_after_discount_minor,
    COALESCE(r.refund_minor, 0)::BIGINT                                   AS refund_minor,
    (fs.sales_after_discount_minor - COALESCE(r.refund_minor, 0))::BIGINT AS net_sales_minor,
    fs.sales_cost_minor,
    COALESCE(r.returned_cost_minor, 0)::BIGINT                            AS returned_cost_minor,
    (fs.sales_cost_minor - COALESCE(r.returned_cost_minor, 0))::BIGINT    AS net_cost_minor,
    (
        (fs.sales_after_discount_minor - COALESCE(r.refund_minor, 0))
        - (fs.sales_cost_minor - COALESCE(r.returned_cost_minor, 0))
    )::BIGINT                                                             AS gross_profit_minor
FROM dwh.fact_sales AS fs
LEFT JOIN ret AS r ON r.line_id = fs.line_id
WHERE fs.line_id = :'line_id';

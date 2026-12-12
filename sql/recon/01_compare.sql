-- sql/recon/01_compare.sql
-- Independent reconciliation: raw.* (source of truth) vs dwh.* (star schema).
-- Reads ONLY raw.* and dwh.* — never stg.* or oltp.*.
-- All monetary metrics are BIGINT in minor currency units.
-- Levels: BATCH, CHANNEL, TOTAL.
-- Parameter: %(batch_id)s  -> reconciles all batches 1..batch_id

WITH online_parsed AS (
    SELECT
        o.batch_id,
        CASE WHEN o.raw_line ~ '^\s*\{.*\}\s*$' THEN o.raw_line::jsonb END AS payload
    FROM raw.online_sales AS o
    WHERE o.batch_id <= %(batch_id)s
),

raw_sales AS (
    SELECT
        p.batch_id,
        'POS'::text                                     AS expected_channel,
        NULLIF(BTRIM(p.store_id), '')                   AS store_id,
        NULLIF(BTRIM(p.line_id), '')                    AS line_id,
        CASE WHEN BTRIM(p.quantity) ~ '^[+-]?[0-9]+$'
             THEN BTRIM(p.quantity)::bigint END         AS qty,
        CASE WHEN BTRIM(p.unit_price_minor) ~ '^[+-]?[0-9]+$'
             THEN BTRIM(p.unit_price_minor)::bigint END AS unit_price,
        CASE WHEN BTRIM(p.unit_discount_minor) ~ '^[+-]?[0-9]+$'
             THEN BTRIM(p.unit_discount_minor)::bigint END AS unit_discount,
        CASE WHEN BTRIM(p.unit_cost_minor) ~ '^[+-]?[0-9]+$'
             THEN BTRIM(p.unit_cost_minor)::bigint END  AS unit_cost
    FROM raw.pos_sales AS p
    WHERE p.batch_id <= %(batch_id)s

    UNION ALL

    SELECT
        o.batch_id,
        'ONLINE'::text,
        NULLIF(BTRIM(o.payload ->> 'store_id'), ''),
        NULLIF(BTRIM(o.payload ->> 'line_id'), ''),
        CASE WHEN BTRIM(o.payload ->> 'quantity') ~ '^[+-]?[0-9]+$'
             THEN BTRIM(o.payload ->> 'quantity')::bigint END,
        CASE WHEN BTRIM(o.payload ->> 'unit_price_minor') ~ '^[+-]?[0-9]+$'
             THEN BTRIM(o.payload ->> 'unit_price_minor')::bigint END,
        CASE WHEN BTRIM(o.payload ->> 'unit_discount_minor') ~ '^[+-]?[0-9]+$'
             THEN BTRIM(o.payload ->> 'unit_discount_minor')::bigint END,
        CASE WHEN BTRIM(o.payload ->> 'unit_cost_minor') ~ '^[+-]?[0-9]+$'
             THEN BTRIM(o.payload ->> 'unit_cost_minor')::bigint END
    FROM online_parsed AS o
    WHERE o.payload IS NOT NULL
),

store_channel AS (
    SELECT DISTINCT ON (BTRIM(store_id))
        BTRIM(store_id) AS store_id,
        BTRIM(channel)  AS channel
    FROM raw.stores
    WHERE NULLIF(BTRIM(store_id), '') IS NOT NULL
    ORDER BY BTRIM(store_id), row_num DESC
),

raw_sales_agg AS (
    SELECT
        rs.batch_id,
        COALESCE(sc.channel, rs.expected_channel) AS channel,
        COUNT(*)::bigint                          AS line_count,
        COALESCE(SUM(rs.qty), 0)::bigint          AS units,
        COALESCE(SUM(rs.qty * (rs.unit_price - rs.unit_discount)), 0)::bigint
                                                  AS sales_after_discount_minor,
        COALESCE(SUM(rs.qty * rs.unit_cost), 0)::bigint
                                                  AS sales_cost_minor
    FROM raw_sales AS rs
    LEFT JOIN store_channel AS sc ON sc.store_id = rs.store_id
    GROUP BY rs.batch_id, COALESCE(sc.channel, rs.expected_channel)
),

raw_returns_agg AS (
    SELECT
        r.batch_id,
        COALESCE(sc.channel, rs.expected_channel, 'UNKNOWN') AS channel,
        COUNT(*)::bigint                                     AS return_count,
        COALESCE(SUM(rq.qty), 0)::bigint                     AS return_units,
        COALESCE(SUM(rq.qty * (rs.unit_price - rs.unit_discount)), 0)::bigint
                                                             AS refund_minor,
        COALESCE(SUM(rq.qty * rs.unit_cost), 0)::bigint      AS returned_cost_minor
    FROM raw.returns AS r
    LEFT JOIN raw_sales AS rs ON rs.line_id = NULLIF(BTRIM(r.line_id), '')
    LEFT JOIN store_channel AS sc ON sc.store_id = rs.store_id
    CROSS JOIN LATERAL (
        SELECT CASE WHEN BTRIM(r.quantity) ~ '^[+-]?[0-9]+$'
                    THEN BTRIM(r.quantity)::bigint END AS qty
    ) AS rq
    WHERE r.batch_id <= %(batch_id)s
    GROUP BY r.batch_id, COALESCE(sc.channel, rs.expected_channel, 'UNKNOWN')
),

dwh_sales_agg AS (
    SELECT
        fs.batch_id,
        ds.channel,
        COUNT(*)::bigint                                        AS line_count,
        COALESCE(SUM(fs.quantity), 0)::bigint                   AS units,
        COALESCE(SUM(fs.sales_after_discount_minor), 0)::bigint AS sales_after_discount_minor,
        COALESCE(SUM(fs.sales_cost_minor), 0)::bigint           AS sales_cost_minor
    FROM dwh.fact_sales AS fs
    JOIN dwh.dim_store AS ds ON ds.store_sk = fs.store_sk
    WHERE fs.batch_id <= %(batch_id)s
    GROUP BY fs.batch_id, ds.channel
),

dwh_returns_agg AS (
    SELECT
        fr.return_batch_id AS batch_id,
        ds.channel,
        COUNT(*)::bigint                                 AS return_count,
        COALESCE(SUM(fr.return_quantity), 0)::bigint     AS return_units,
        COALESCE(SUM(fr.refund_minor), 0)::bigint        AS refund_minor,
        COALESCE(SUM(fr.returned_cost_minor), 0)::bigint AS returned_cost_minor
    FROM dwh.fact_returns AS fr
    JOIN dwh.dim_store AS ds ON ds.store_sk = fr.store_sk
    WHERE fr.return_batch_id <= %(batch_id)s
    GROUP BY fr.return_batch_id, ds.channel
),

unified AS (
    SELECT batch_id, channel, 'sales_line_count' AS metric,
           line_count AS raw_value, NULL::bigint AS dwh_value FROM raw_sales_agg
    UNION ALL SELECT batch_id, channel, 'sales_units',
           units, NULL FROM raw_sales_agg
    UNION ALL SELECT batch_id, channel, 'sales_after_discount_minor',
           sales_after_discount_minor, NULL FROM raw_sales_agg
    UNION ALL SELECT batch_id, channel, 'sales_cost_minor',
           sales_cost_minor, NULL FROM raw_sales_agg
    UNION ALL SELECT batch_id, channel, 'sales_line_count',
           NULL, line_count FROM dwh_sales_agg
    UNION ALL SELECT batch_id, channel, 'sales_units',
           NULL, units FROM dwh_sales_agg
    UNION ALL SELECT batch_id, channel, 'sales_after_discount_minor',
           NULL, sales_after_discount_minor FROM dwh_sales_agg
    UNION ALL SELECT batch_id, channel, 'sales_cost_minor',
           NULL, sales_cost_minor FROM dwh_sales_agg
    UNION ALL SELECT batch_id, channel, 'returns_count',
           return_count, NULL FROM raw_returns_agg
    UNION ALL SELECT batch_id, channel, 'returns_units',
           return_units, NULL FROM raw_returns_agg
    UNION ALL SELECT batch_id, channel, 'refund_minor',
           refund_minor, NULL FROM raw_returns_agg
    UNION ALL SELECT batch_id, channel, 'returned_cost_minor',
           returned_cost_minor, NULL FROM raw_returns_agg
    UNION ALL SELECT batch_id, channel, 'returns_count',
           NULL, return_count FROM dwh_returns_agg
    UNION ALL SELECT batch_id, channel, 'returns_units',
           NULL, return_units FROM dwh_returns_agg
    UNION ALL SELECT batch_id, channel, 'refund_minor',
           NULL, refund_minor FROM dwh_returns_agg
    UNION ALL SELECT batch_id, channel, 'returned_cost_minor',
           NULL, returned_cost_minor FROM dwh_returns_agg
),

per_batch AS (
    SELECT
        batch_id,
        channel,
        metric,
        COALESCE(SUM(raw_value), 0)::bigint AS raw_value,
        COALESCE(SUM(dwh_value), 0)::bigint AS dwh_value
    FROM unified
    GROUP BY batch_id, channel, metric
),

per_channel AS (
    SELECT
        channel,
        metric,
        COALESCE(SUM(raw_value), 0)::bigint AS raw_value,
        COALESCE(SUM(dwh_value), 0)::bigint AS dwh_value
    FROM per_batch
    GROUP BY channel, metric
),

per_total AS (
    SELECT
        metric,
        COALESCE(SUM(raw_value), 0)::bigint AS raw_value,
        COALESCE(SUM(dwh_value), 0)::bigint AS dwh_value
    FROM per_batch
    GROUP BY metric
)

SELECT
    'BATCH'::text AS level,
    channel,
    batch_id,
    metric,
    raw_value,
    dwh_value,
    (raw_value - dwh_value)::bigint AS diff
FROM per_batch

UNION ALL

SELECT 'CHANNEL'::text, channel, NULL::smallint, metric,
       raw_value, dwh_value, (raw_value - dwh_value)::bigint
FROM per_channel

UNION ALL

SELECT 'TOTAL'::text, 'ALL'::text, NULL::smallint, metric,
       raw_value, dwh_value, (raw_value - dwh_value)::bigint
FROM per_total

ORDER BY level, channel NULLS FIRST, batch_id NULLS FIRST, metric;

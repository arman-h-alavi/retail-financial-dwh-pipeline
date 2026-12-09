"""OLTP -> DWH loader implementing Star Schema and SCD Type 2."""

from __future__ import annotations

import logging
from pathlib import Path

import psycopg

from retail.common import connect

logger = logging.getLogger(__name__)

# Locate sql/20_dwh.sql relative to the repository root
REPO_ROOT = Path(__file__).resolve().parents[3]
DDL_PATH = REPO_ROOT / "sql" / "20_dwh.sql"

# -----------------------------------------------------------------------------
# SQL statements (explicit SQL, no ORM — per 00_TEAM_CONTRACT.md Section 3)
# -----------------------------------------------------------------------------

SQL_CHECK_PREV_BATCH = """
SELECT EXISTS (
    SELECT 1 FROM dwh.fact_sales WHERE batch_id = %s
);
"""

SQL_UPSERT_DIM_STORE = """
INSERT INTO dwh.dim_store (store_id, channel, region)
SELECT store_id, channel, region
FROM oltp.store
ON CONFLICT (store_id) DO UPDATE
SET channel = EXCLUDED.channel,
    region  = EXCLUDED.region
WHERE dwh.dim_store.channel IS DISTINCT FROM EXCLUDED.channel
   OR dwh.dim_store.region  IS DISTINCT FROM EXCLUDED.region;
"""

SQL_UPSERT_DIM_PRODUCT = """
INSERT INTO dwh.dim_product (product_id, category, product_name)
SELECT product_id, category, product_name
FROM oltp.product
ON CONFLICT (product_id) DO UPDATE
SET category     = EXCLUDED.category,
    product_name = EXCLUDED.product_name
WHERE dwh.dim_product.category     IS DISTINCT FROM EXCLUDED.category
   OR dwh.dim_product.product_name IS DISTINCT FROM EXCLUDED.product_name;
"""

# Shared CTE that builds the clean SCD Type 2 timeline from oltp.customer_segment_history:
# 1. Filters out no-op changes where segment equals the previous version's segment.
# 2. Computes half-open [valid_from, valid_to) intervals with '9999-12-31T00:00:00Z' for current.
_CTE_CUSTOMER_VERSIONS = """
WITH ordered_hist AS (
    SELECT
        h.customer_id,
        h.segment,
        c.region,
        h.effective_ts,
        LAG(h.segment) OVER (
            PARTITION BY h.customer_id
            ORDER BY h.effective_ts
        ) AS prev_segment
    FROM oltp.customer_segment_history AS h
    JOIN oltp.customer AS c
      ON c.customer_id = h.customer_id
),
dedup_hist AS (
    SELECT customer_id, segment, region, effective_ts
    FROM ordered_hist
    WHERE prev_segment IS NULL
       OR segment IS DISTINCT FROM prev_segment
),
versions AS (
    SELECT
        customer_id,
        segment,
        region,
        effective_ts AS valid_from,
        LEAD(effective_ts, 1, TIMESTAMPTZ '9999-12-31T00:00:00Z') OVER (
            PARTITION BY customer_id
            ORDER BY effective_ts
        ) AS valid_to,
        (
            LEAD(effective_ts) OVER (
                PARTITION BY customer_id
                ORDER BY effective_ts
            ) IS NULL
        ) AS is_current
    FROM dedup_hist
)
"""

# Step A: Close/update existing versions FIRST so valid_to shrinks and is_current
# becomes false before any new version is inserted (prevents GiST & partial-index conflicts).
SQL_SCD2_UPDATE_EXISTING = (
    _CTE_CUSTOMER_VERSIONS
    + """
UPDATE dwh.dim_customer AS tgt
SET segment    = src.segment,
    region     = src.region,
    valid_to   = src.valid_to,
    is_current = src.is_current
FROM versions AS src
WHERE tgt.customer_id = src.customer_id
  AND tgt.valid_from  = src.valid_from
  AND (
      tgt.segment    IS DISTINCT FROM src.segment
   OR tgt.region     IS DISTINCT FROM src.region
   OR tgt.valid_to   IS DISTINCT FROM src.valid_to
   OR tgt.is_current IS DISTINCT FROM src.is_current
  );
"""
)

# Step B: Insert only genuinely new (customer_id, valid_from) versions.
# Never deletes or regenerates existing customer_sk values.
SQL_SCD2_INSERT_NEW = (
    _CTE_CUSTOMER_VERSIONS
    + """
INSERT INTO dwh.dim_customer (
    customer_id, segment, region, valid_from, valid_to, is_current
)
SELECT
    src.customer_id,
    src.segment,
    src.region,
    src.valid_from,
    src.valid_to,
    src.is_current
FROM versions AS src
WHERE NOT EXISTS (
    SELECT 1
    FROM dwh.dim_customer AS tgt
    WHERE tgt.customer_id = src.customer_id
      AND tgt.valid_from  = src.valid_from
)
ORDER BY src.customer_id, src.valid_from;
"""
)

# Verify every sales line in batch N matches EXACTLY 1 SCD2 customer version
SQL_CHECK_SALES_SCD_MATCH = """
SELECT
    l.line_id,
    o.customer_id,
    o.order_ts,
    COUNT(dc.customer_sk) AS match_count
FROM oltp.order_line AS l
JOIN oltp.sales_order AS o
  ON o.order_id = l.order_id
LEFT JOIN dwh.dim_customer AS dc
  ON dc.customer_id = o.customer_id
 AND o.order_ts >= dc.valid_from
 AND o.order_ts <  dc.valid_to
WHERE l.batch_id = %s
GROUP BY l.line_id, o.customer_id, o.order_ts
HAVING COUNT(dc.customer_sk) <> 1
LIMIT 5;
"""

SQL_UPSERT_FACT_SALES = """
INSERT INTO dwh.fact_sales (
    line_id,
    order_id,
    order_ts,
    order_date_key,
    batch_id,
    customer_sk,
    product_sk,
    store_sk,
    quantity,
    unit_price_minor,
    unit_discount_minor,
    unit_cost_minor,
    sales_after_discount_minor,
    sales_cost_minor
)
SELECT
    l.line_id,
    o.order_id,
    o.order_ts,
    TO_CHAR(o.order_ts AT TIME ZONE 'UTC', 'YYYYMMDD')::INT AS order_date_key,
    l.batch_id,
    dc.customer_sk,
    dp.product_sk,
    ds.store_sk,
    l.quantity,
    l.unit_price_minor,
    l.unit_discount_minor,
    l.unit_cost_minor,
    l.quantity::BIGINT * (l.unit_price_minor - l.unit_discount_minor)
        AS sales_after_discount_minor,
    l.quantity::BIGINT * l.unit_cost_minor
        AS sales_cost_minor
FROM oltp.order_line AS l
JOIN oltp.sales_order AS o
  ON o.order_id = l.order_id
JOIN dwh.dim_customer AS dc
  ON dc.customer_id = o.customer_id
 AND o.order_ts >= dc.valid_from
 AND o.order_ts <  dc.valid_to
JOIN dwh.dim_product AS dp
  ON dp.product_id = l.product_id
JOIN dwh.dim_store AS ds
  ON ds.store_id = o.store_id
WHERE l.batch_id = %s
ON CONFLICT (line_id) DO UPDATE
SET order_id                   = EXCLUDED.order_id,
    order_ts                   = EXCLUDED.order_ts,
    order_date_key             = EXCLUDED.order_date_key,
    batch_id                   = EXCLUDED.batch_id,
    customer_sk                = EXCLUDED.customer_sk,
    product_sk                 = EXCLUDED.product_sk,
    store_sk                   = EXCLUDED.store_sk,
    quantity                   = EXCLUDED.quantity,
    unit_price_minor           = EXCLUDED.unit_price_minor,
    unit_discount_minor        = EXCLUDED.unit_discount_minor,
    unit_cost_minor            = EXCLUDED.unit_cost_minor,
    sales_after_discount_minor = EXCLUDED.sales_after_discount_minor,
    sales_cost_minor           = EXCLUDED.sales_cost_minor;
"""

# Verify every return in batch N has its original sale already in dwh.fact_sales
SQL_CHECK_RETURN_PARENTS = """
SELECT r.return_id, r.line_id
FROM oltp.return_item AS r
LEFT JOIN dwh.fact_sales AS fs
  ON fs.line_id = r.line_id
WHERE r.batch_id = %s
  AND fs.line_id IS NULL
LIMIT 5;
"""

# Returns inherit customer_sk, product_sk, store_sk, sale_date_key, sale_batch_id
# verbatim from the original dwh.fact_sales row (never the current customer version).
SQL_UPSERT_FACT_RETURNS = """
INSERT INTO dwh.fact_returns (
    return_id,
    line_id,
    return_ts,
    return_date_key,
    return_batch_id,
    sale_date_key,
    sale_batch_id,
    customer_sk,
    product_sk,
    store_sk,
    return_quantity,
    refund_minor,
    returned_cost_minor
)
SELECT
    r.return_id,
    r.line_id,
    r.return_ts,
    TO_CHAR(r.return_ts AT TIME ZONE 'UTC', 'YYYYMMDD')::INT AS return_date_key,
    r.batch_id                                              AS return_batch_id,
    fs.order_date_key                                       AS sale_date_key,
    fs.batch_id                                             AS sale_batch_id,
    fs.customer_sk,
    fs.product_sk,
    fs.store_sk,
    r.quantity                                              AS return_quantity,
    r.quantity::BIGINT * (fs.unit_price_minor - fs.unit_discount_minor)
        AS refund_minor,
    r.quantity::BIGINT * fs.unit_cost_minor
        AS returned_cost_minor
FROM oltp.return_item AS r
JOIN dwh.fact_sales AS fs
  ON fs.line_id = r.line_id
WHERE r.batch_id = %s
ON CONFLICT (return_id) DO UPDATE
SET line_id             = EXCLUDED.line_id,
    return_ts           = EXCLUDED.return_ts,
    return_date_key     = EXCLUDED.return_date_key,
    return_batch_id     = EXCLUDED.return_batch_id,
    sale_date_key       = EXCLUDED.sale_date_key,
    sale_batch_id       = EXCLUDED.sale_batch_id,
    customer_sk         = EXCLUDED.customer_sk,
    product_sk          = EXCLUDED.product_sk,
    store_sk            = EXCLUDED.store_sk,
    return_quantity     = EXCLUDED.return_quantity,
    refund_minor        = EXCLUDED.refund_minor,
    returned_cost_minor = EXCLUDED.returned_cost_minor;
"""


def init_dwh(conn: psycopg.Connection | None = None) -> None:
    """Execute sql/20_dwh.sql idempotently inside a single transaction."""
    sql_text = DDL_PATH.read_text(encoding="utf-8")
    owns_conn = conn is None
    if owns_conn:
        conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute(sql_text)
        if owns_conn:
            conn.commit()
        logger.info("Initialized dwh schema from %s", DDL_PATH)
    except Exception:
        if owns_conn:
            conn.rollback()
        raise
    finally:
        if owns_conn:
            conn.close()


def load_batch(batch_id: int, conn: psycopg.Connection | None = None) -> dict[str, int]:
    """Load dimensions (with SCD2) and facts for batch_id in one transaction."""
    if batch_id not in (1, 2, 3):
        raise ValueError(f"batch_id must be 1, 2, or 3; got {batch_id}")

    owns_conn = conn is None
    if owns_conn:
        conn = connect()

    try:
        with conn.cursor() as cur:
            # 1. Enforce sequential batch order (Batch 1 -> 2 -> 3)
            if batch_id > 1:
                cur.execute(SQL_CHECK_PREV_BATCH, (batch_id - 1,))
                prev_loaded = cur.fetchone()[0]
                if not prev_loaded:
                    raise RuntimeError(
                        f"Cannot load batch {batch_id}: previous batch "
                        f"{batch_id - 1} has not been loaded into dwh.fact_sales yet."
                    )

            # 2. Type 1 dimensions
            cur.execute(SQL_UPSERT_DIM_STORE)
            cur.execute(SQL_UPSERT_DIM_PRODUCT)

            # 3. SCD Type 2 dim_customer (close existing versions first, then insert new)
            cur.execute(SQL_SCD2_UPDATE_EXISTING)
            closed_or_updated = cur.rowcount
            cur.execute(SQL_SCD2_INSERT_NEW)
            inserted_versions = cur.rowcount
            logger.info(
                "dim_customer SCD2 sync: updated=%d, inserted=%d",
                closed_or_updated,
                inserted_versions,
            )

            # 4. fact_sales (verify exact 1-to-1 temporal match first)
            cur.execute(SQL_CHECK_SALES_SCD_MATCH, (batch_id,))
            bad_sales = cur.fetchall()
            if bad_sales:
                raise ValueError(
                    f"Temporal SCD2 lookup failed for {len(bad_sales)} sales line(s) "
                    f"in batch {batch_id} (sample: {bad_sales[0]})."
                )

            cur.execute(SQL_UPSERT_FACT_SALES, (batch_id,))
            sales_loaded = cur.rowcount

            # 5. fact_returns (verify parent sales exist in dwh.fact_sales)
            cur.execute(SQL_CHECK_RETURN_PARENTS, (batch_id,))
            orphan_returns = cur.fetchall()
            if orphan_returns:
                raise ValueError(
                    f"Missing original sale in dwh.fact_sales for return(s) "
                    f"in batch {batch_id} (sample: {orphan_returns[0]})."
                )

            cur.execute(SQL_UPSERT_FACT_RETURNS, (batch_id,))
            returns_loaded = cur.rowcount

        if owns_conn:
            conn.commit()

        total_rows = sales_loaded + returns_loaded
        logger.info(
            "Loaded batch %d into dwh: sales=%d, returns=%d",
            batch_id,
            sales_loaded,
            returns_loaded,
        )
        return {
            "rows_in": total_rows,
            "rows_valid": total_rows,
            "rows_rejected": 0,
            "rows_duplicate": 0,
            "sales_loaded": sales_loaded,
            "returns_loaded": returns_loaded,
        }
    except Exception:
        if owns_conn:
            conn.rollback()
        raise
    finally:
        if owns_conn:
            conn.close()

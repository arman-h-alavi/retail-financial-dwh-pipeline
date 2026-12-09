from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import psycopg

from retail.common.config import dataset
from retail.common.db import connect

INT_REGEX = r"^[+-]?[0-9]+$"
TS_REGEX = r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:?\d{2})$"
JSON_OBJ_REGEX = r"^\s*\{.*\}\s*$"


def sync_reference_entities(cur: psycopg.Cursor[Any], batch_id: int) -> None:
    """Populate oltp.product, oltp.store, oltp.customer, and oltp.customer_segment_history."""
    cur.execute(
        """
        INSERT INTO oltp.product (product_id, category, product_name)
        SELECT DISTINCT ON (BTRIM(product_id))
            BTRIM(product_id),
            BTRIM(category),
            BTRIM(product_name)
        FROM raw.products
        WHERE NULLIF(BTRIM(product_id), '') IS NOT NULL
        ORDER BY BTRIM(product_id), row_num DESC
        ON CONFLICT (product_id) DO UPDATE
        SET category     = EXCLUDED.category,
            product_name = EXCLUDED.product_name;
        """
    )

    cur.execute(
        """
        INSERT INTO oltp.store (store_id, channel, region)
        SELECT DISTINCT ON (BTRIM(store_id))
            BTRIM(store_id),
            BTRIM(channel),
            BTRIM(region)
        FROM raw.stores
        WHERE NULLIF(BTRIM(store_id), '') IS NOT NULL
        ORDER BY BTRIM(store_id), row_num DESC
        ON CONFLICT (store_id) DO UPDATE
        SET channel = EXCLUDED.channel,
            region  = EXCLUDED.region;
        """
    )

    cur.execute(
        """
        INSERT INTO oltp.customer (customer_id, segment, region)
        SELECT DISTINCT ON (BTRIM(customer_id))
            BTRIM(customer_id),
            BTRIM(segment),
            BTRIM(region)
        FROM raw.customers
        WHERE NULLIF(BTRIM(customer_id), '') IS NOT NULL
        ORDER BY BTRIM(customer_id), row_num DESC
        ON CONFLICT (customer_id) DO UPDATE
        SET region = EXCLUDED.region;
        """
    )

    # Initial segment snapshot at 1900-01-01T00:00:00Z
    cur.execute(
        """
        INSERT INTO oltp.customer_segment_history (customer_id, segment, effective_ts, source)
        SELECT DISTINCT ON (BTRIM(customer_id))
            BTRIM(customer_id),
            BTRIM(segment),
            TIMESTAMPTZ '1900-01-01T00:00:00Z',
            'INITIAL'
        FROM raw.customers
        WHERE NULLIF(BTRIM(customer_id), '') IS NOT NULL
        ORDER BY BTRIM(customer_id), row_num DESC
        ON CONFLICT (customer_id, effective_ts) DO NOTHING;
        """
    )

    # Apply segment changes effective strictly before period_end(batch_id)
    if batch_id > 0:
        cur.execute(
            """
            WITH parsed_changes AS (
                SELECT
                    BTRIM(c.customer_id) AS customer_id,
                    BTRIM(c.segment)     AS segment,
                    CASE
                        WHEN NULLIF(BTRIM(c.effective_ts), '') ~ %(ts_regex)s
                            THEN NULLIF(BTRIM(c.effective_ts), '')::timestamptz
                    END AS effective_ts,
                    c.row_num
                FROM raw.customer_changes c
                WHERE NULLIF(BTRIM(c.customer_id), '') IS NOT NULL
            )
            INSERT INTO oltp.customer_segment_history (customer_id, segment, effective_ts, source)
            SELECT DISTINCT ON (pc.customer_id, pc.effective_ts)
                pc.customer_id,
                pc.segment,
                pc.effective_ts,
                'CHANGE'
            FROM parsed_changes pc
            JOIN ops.batch b ON b.batch_id = %(batch_id)s
            WHERE pc.effective_ts IS NOT NULL
              AND pc.effective_ts < b.period_end
            ORDER BY pc.customer_id, pc.effective_ts, pc.row_num DESC
            ON CONFLICT (customer_id, effective_ts) DO UPDATE
            SET segment = EXCLUDED.segment;
            """,
            {"batch_id": batch_id, "ts_regex": TS_REGEX},
        )

    # Sync oltp.customer.segment to the latest recorded history version
    cur.execute(
        """
        WITH latest AS (
            SELECT DISTINCT ON (customer_id)
                customer_id,
                segment
            FROM oltp.customer_segment_history
            ORDER BY customer_id, effective_ts DESC
        )
        UPDATE oltp.customer c
        SET segment = l.segment
        FROM latest l
        WHERE c.customer_id = l.customer_id
          AND c.segment IS DISTINCT FROM l.segment;
        """
    )


def validate_sales_batch(
    cur: psycopg.Cursor[Any],
    batch_id: int,
    validated_at: datetime,
    *,
    fixture_mode: bool = False,
) -> None:
    cur.execute("DELETE FROM stg.sales_line WHERE batch_id = %s", (batch_id,))

    sql = """
    WITH online_parsed AS (
        SELECT
            batch_id,
            'ONLINE'::text AS expected_channel,
            source_file,
            row_num,
            (raw_line ~ %(json_regex)s) AS is_valid_json,
            CASE
                WHEN raw_line ~ %(json_regex)s THEN raw_line::jsonb
            END AS payload
        FROM raw.online_sales
        WHERE batch_id = %(batch_id)s
    ),
    unified_raw AS (
        SELECT
            batch_id,
            'POS'::text AS expected_channel,
            source_file,
            row_num,
            NULLIF(BTRIM(line_id), '')             AS line_id_txt,
            NULLIF(BTRIM(order_id), '')            AS order_id_txt,
            NULLIF(BTRIM(order_ts), '')            AS order_ts_txt,
            NULLIF(BTRIM(customer_id), '')         AS customer_id_txt,
            NULLIF(BTRIM(product_id), '')          AS product_id_txt,
            NULLIF(BTRIM(store_id), '')            AS store_id_txt,
            NULLIF(BTRIM(quantity), '')            AS quantity_txt,
            NULLIF(BTRIM(unit_price_minor), '')    AS unit_price_txt,
            NULLIF(BTRIM(unit_discount_minor), '') AS unit_discount_txt,
            NULLIF(BTRIM(unit_cost_minor), '')     AS unit_cost_txt,
            true                                   AS is_valid_json
        FROM raw.pos_sales
        WHERE batch_id = %(batch_id)s

        UNION ALL

        SELECT
            batch_id,
            expected_channel,
            source_file,
            row_num,
            CASE WHEN is_valid_json THEN NULLIF(BTRIM(payload ->> 'line_id'), '') END,
            CASE WHEN is_valid_json THEN NULLIF(BTRIM(payload ->> 'order_id'), '') END,
            CASE WHEN is_valid_json THEN NULLIF(BTRIM(payload ->> 'order_ts'), '') END,
            CASE WHEN is_valid_json THEN NULLIF(BTRIM(payload ->> 'customer_id'), '') END,
            CASE WHEN is_valid_json THEN NULLIF(BTRIM(payload ->> 'product_id'), '') END,
            CASE WHEN is_valid_json THEN NULLIF(BTRIM(payload ->> 'store_id'), '') END,
            CASE WHEN is_valid_json THEN NULLIF(BTRIM(payload ->> 'quantity'), '') END,
            CASE WHEN is_valid_json THEN NULLIF(BTRIM(payload ->> 'unit_price_minor'), '') END,
            CASE WHEN is_valid_json THEN NULLIF(BTRIM(payload ->> 'unit_discount_minor'), '') END,
            CASE WHEN is_valid_json THEN NULLIF(BTRIM(payload ->> 'unit_cost_minor'), '') END,
            is_valid_json
        FROM online_parsed
    ),
    parsed AS (
        SELECT
            u.*,
            CASE WHEN u.order_ts_txt ~ %(ts_regex)s THEN u.order_ts_txt::timestamptz END AS order_ts_val,
            CASE WHEN u.quantity_txt ~ %(int_regex)s THEN u.quantity_txt::int END AS quantity_val,
            CASE WHEN u.unit_price_txt ~ %(int_regex)s THEN u.unit_price_txt::bigint END AS unit_price_val,
            CASE WHEN u.unit_discount_txt ~ %(int_regex)s THEN u.unit_discount_txt::bigint END AS unit_discount_val,
            CASE WHEN u.unit_cost_txt ~ %(int_regex)s THEN u.unit_cost_txt::bigint END AS unit_cost_val,
            (c.customer_id IS NOT NULL) AS has_customer,
            (p.product_id IS NOT NULL)  AS has_product,
            (s.store_id IS NOT NULL)    AS has_store,
            s.channel                   AS store_channel
        FROM unified_raw u
        LEFT JOIN oltp.customer c ON c.customer_id = u.customer_id_txt
        LEFT JOIN oltp.product  p ON p.product_id  = u.product_id_txt
        LEFT JOIN oltp.store    s ON s.store_id    = u.store_id_txt
    ),
    base_rules AS (
        SELECT
            p.*,
            CASE
                WHEN NOT p.is_valid_json THEN 'INVALID_TYPE'
                WHEN p.line_id_txt IS NULL
                  OR p.order_id_txt IS NULL
                  OR p.order_ts_txt IS NULL
                  OR p.customer_id_txt IS NULL
                  OR p.product_id_txt IS NULL
                  OR p.store_id_txt IS NULL
                  OR p.quantity_txt IS NULL
                  OR p.unit_price_txt IS NULL
                  OR p.unit_discount_txt IS NULL
                  OR p.unit_cost_txt IS NULL
                    THEN 'NULL_REQUIRED_FIELD'
                WHEN p.order_ts_val IS NULL
                  OR p.quantity_val IS NULL
                  OR p.unit_price_val IS NULL
                  OR p.unit_discount_val IS NULL
                  OR p.unit_cost_val IS NULL
                    THEN 'INVALID_TYPE'
                WHEN p.quantity_val <= 0
                    THEN 'NON_POSITIVE_QUANTITY'
                WHEN p.unit_price_val < 0
                  OR p.unit_discount_val < 0
                  OR p.unit_cost_val < 0
                  OR p.unit_discount_val > p.unit_price_val
                    THEN 'INVALID_AMOUNT'
                WHEN NOT p.has_customer
                    THEN 'UNKNOWN_CUSTOMER'
                WHEN NOT p.has_product
                    THEN 'UNKNOWN_PRODUCT'
                WHEN NOT p.has_store
                    THEN 'UNKNOWN_STORE'
                WHEN NOT %(fixture_mode)s AND p.store_channel <> p.expected_channel
                    THEN 'CHANNEL_MISMATCH'
                ELSE NULL
            END AS early_reject
        FROM parsed p
    ),
    order_headers AS (
        SELECT
            order_id,
            COUNT(DISTINCT (order_ts, customer_id, store_id)) AS header_variants
        FROM (
            SELECT
                order_id_txt    AS order_id,
                order_ts_val    AS order_ts,
                customer_id_txt AS customer_id,
                store_id_txt    AS store_id
            FROM base_rules
            WHERE early_reject IS NULL
            UNION ALL
            SELECT
                so.order_id,
                so.order_ts,
                so.customer_id,
                so.store_id
            FROM oltp.sales_order so
            WHERE so.batch_id < %(batch_id)s
        ) h
        GROUP BY order_id
    ),
    order_consistency AS (
        SELECT
            b.*,
            CASE
                WHEN b.early_reject IS NOT NULL THEN b.early_reject
                WHEN COALESCE(oh.header_variants, 1) > 1 THEN 'INCONSISTENT_ORDER'
                ELSE NULL
            END AS pre_dup_reject
        FROM base_rules b
        LEFT JOIN order_headers oh ON oh.order_id = b.order_id_txt
    ),
    final_eval AS (
        SELECT
            o.*,
            CASE
                WHEN o.pre_dup_reject IS NOT NULL THEN 'REJECTED'
                WHEN EXISTS (
                    SELECT 1
                    FROM oltp.order_line ol
                    WHERE ol.line_id = o.line_id_txt
                      AND ol.batch_id < %(batch_id)s
                )
                  OR ROW_NUMBER() OVER (
                      PARTITION BY CASE WHEN o.pre_dup_reject IS NULL THEN o.line_id_txt END
                      ORDER BY o.batch_id, o.source_file, o.row_num
                  ) > 1
                    THEN 'DUPLICATE'
                ELSE 'VALID'
            END AS status,
            CASE
                WHEN o.pre_dup_reject IS NOT NULL THEN o.pre_dup_reject
                WHEN EXISTS (
                    SELECT 1
                    FROM oltp.order_line ol
                    WHERE ol.line_id = o.line_id_txt
                      AND ol.batch_id < %(batch_id)s
                )
                  OR ROW_NUMBER() OVER (
                      PARTITION BY CASE WHEN o.pre_dup_reject IS NULL THEN o.line_id_txt END
                      ORDER BY o.batch_id, o.source_file, o.row_num
                  ) > 1
                    THEN 'DUPLICATE_LINE_ID'
                ELSE NULL
            END AS reject_reason
        FROM order_consistency o
    )
    INSERT INTO stg.sales_line (
        batch_id, channel, source_file, row_num,
        line_id, order_id, order_ts, customer_id, product_id, store_id,
        quantity, unit_price_minor, unit_discount_minor, unit_cost_minor,
        status, reject_reason, validated_at
    )
    SELECT
        batch_id,
        CASE WHEN %(fixture_mode)s THEN COALESCE(store_channel, expected_channel) ELSE expected_channel END,
        source_file,
        row_num,
        line_id_txt,
        order_id_txt,
        order_ts_val,
        customer_id_txt,
        product_id_txt,
        store_id_txt,
        quantity_val,
        unit_price_val,
        unit_discount_val,
        unit_cost_val,
        status,
        reject_reason,
        %(validated_at)s
    FROM final_eval;
    """

    cur.execute(
        sql,
        {
            "batch_id": batch_id,
            "int_regex": INT_REGEX,
            "ts_regex": TS_REGEX,
            "json_regex": JSON_OBJ_REGEX,
            "fixture_mode": fixture_mode,
            "validated_at": validated_at,
        },
    )


def upsert_oltp_sales(cur: psycopg.Cursor[Any], batch_id: int) -> None:
    cur.execute(
        """
        INSERT INTO oltp.sales_order (order_id, order_ts, customer_id, store_id, batch_id)
        SELECT DISTINCT ON (order_id)
            order_id,
            order_ts,
            customer_id,
            store_id,
            batch_id
        FROM stg.sales_line
        WHERE batch_id = %s
          AND status = 'VALID'
        ORDER BY order_id, row_num
        ON CONFLICT (order_id) DO UPDATE
        SET order_ts    = EXCLUDED.order_ts,
            customer_id = EXCLUDED.customer_id,
            store_id    = EXCLUDED.store_id,
            batch_id    = EXCLUDED.batch_id;
        """,
        (batch_id,),
    )

    cur.execute(
        """
        INSERT INTO oltp.order_line (
            line_id, order_id, product_id, quantity,
            unit_price_minor, unit_discount_minor, unit_cost_minor, batch_id
        )
        SELECT
            line_id,
            order_id,
            product_id,
            quantity,
            unit_price_minor,
            unit_discount_minor,
            unit_cost_minor,
            batch_id
        FROM stg.sales_line
        WHERE batch_id = %s
          AND status = 'VALID'
        ON CONFLICT (line_id) DO UPDATE
        SET order_id            = EXCLUDED.order_id,
            product_id          = EXCLUDED.product_id,
            quantity            = EXCLUDED.quantity,
            unit_price_minor    = EXCLUDED.unit_price_minor,
            unit_discount_minor = EXCLUDED.unit_discount_minor,
            unit_cost_minor     = EXCLUDED.unit_cost_minor,
            batch_id            = EXCLUDED.batch_id;
        """,
        (batch_id,),
    )


def validate_and_upsert_returns(cur: psycopg.Cursor[Any], batch_id: int, validated_at: datetime) -> None:
    cur.execute("DELETE FROM stg.return_item WHERE batch_id = %s", (batch_id,))

    sql = """
    WITH raw_clean AS (
        SELECT
            r.batch_id,
            r.source_file,
            r.row_num,
            NULLIF(BTRIM(r.return_id), '') AS return_id_txt,
            NULLIF(BTRIM(r.line_id), '')   AS line_id_txt,
            NULLIF(BTRIM(r.return_ts), '') AS return_ts_txt,
            NULLIF(BTRIM(r.quantity), '')  AS quantity_txt
        FROM raw.returns r
        WHERE r.batch_id = %(batch_id)s
    ),
    parsed AS (
        SELECT
            rc.*,
            CASE WHEN rc.return_ts_txt ~ %(ts_regex)s THEN rc.return_ts_txt::timestamptz END AS return_ts_val,
            CASE WHEN rc.quantity_txt ~ %(int_regex)s THEN rc.quantity_txt::int END AS quantity_val,
            ol.line_id   AS matched_line_id,
            ol.quantity  AS sold_quantity,
            so.order_ts  AS sale_order_ts,
            COALESCE(prior.prior_qty, 0) AS prior_returned_qty
        FROM raw_clean rc
        LEFT JOIN oltp.order_line ol ON ol.line_id = rc.line_id_txt
        LEFT JOIN oltp.sales_order so ON so.order_id = ol.order_id
        LEFT JOIN (
            SELECT line_id, SUM(quantity)::bigint AS prior_qty
            FROM oltp.return_item
            WHERE batch_id < %(batch_id)s
            GROUP BY line_id
        ) prior ON prior.line_id = rc.line_id_txt
    ),
    base_rules AS (
        SELECT
            p.*,
            CASE
                WHEN p.return_id_txt IS NULL
                  OR p.line_id_txt IS NULL
                  OR p.return_ts_txt IS NULL
                  OR p.quantity_txt IS NULL
                    THEN 'NULL_REQUIRED_FIELD'
                WHEN p.return_ts_val IS NULL
                  OR p.quantity_val IS NULL
                    THEN 'INVALID_TYPE'
                WHEN p.quantity_val <= 0
                    THEN 'NON_POSITIVE_QUANTITY'
                WHEN p.matched_line_id IS NULL
                    THEN 'ORPHAN_RETURN'
                WHEN p.return_ts_val < p.sale_order_ts
                    THEN 'RETURN_BEFORE_SALE'
                ELSE NULL
            END AS early_reject
        FROM parsed p
    ),
    qty_and_dup AS (
        SELECT
            b.*,
            CASE
                WHEN b.early_reject IS NOT NULL THEN b.early_reject
                WHEN (
                    b.prior_returned_qty + SUM(
                        CASE WHEN b.early_reject IS NULL THEN b.quantity_val::bigint ELSE 0 END
                    ) OVER (
                        PARTITION BY b.line_id_txt
                        ORDER BY b.batch_id, b.source_file, b.row_num
                        ROWS UNBOUNDED PRECEDING
                    )
                ) > b.sold_quantity
                    THEN 'RETURN_QTY_EXCEEDS_SOLD'
                ELSE NULL
            END AS pre_dup_reject
        FROM base_rules b
    ),
    final_eval AS (
        SELECT
            q.*,
            CASE
                WHEN q.pre_dup_reject IS NOT NULL THEN 'REJECTED'
                WHEN EXISTS (
                    SELECT 1
                    FROM oltp.return_item ri
                    WHERE ri.return_id = q.return_id_txt
                      AND ri.batch_id < %(batch_id)s
                )
                  OR ROW_NUMBER() OVER (
                      PARTITION BY CASE WHEN q.pre_dup_reject IS NULL THEN q.return_id_txt END
                      ORDER BY q.batch_id, q.source_file, q.row_num
                  ) > 1
                    THEN 'DUPLICATE'
                ELSE 'VALID'
            END AS status,
            CASE
                WHEN q.pre_dup_reject IS NOT NULL THEN q.pre_dup_reject
                WHEN EXISTS (
                    SELECT 1
                    FROM oltp.return_item ri
                    WHERE ri.return_id = q.return_id_txt
                      AND ri.batch_id < %(batch_id)s
                )
                  OR ROW_NUMBER() OVER (
                      PARTITION BY CASE WHEN q.pre_dup_reject IS NULL THEN q.return_id_txt END
                      ORDER BY q.batch_id, q.source_file, q.row_num
                  ) > 1
                    THEN 'DUPLICATE_RETURN_ID'
                ELSE NULL
            END AS reject_reason
        FROM qty_and_dup q
    )
    INSERT INTO stg.return_item (
        batch_id, source_file, row_num, return_id, line_id, return_ts, quantity,
        status, reject_reason, validated_at
    )
    SELECT
        batch_id, source_file, row_num, return_id_txt, line_id_txt, return_ts_val, quantity_val,
        status, reject_reason, %(validated_at)s
    FROM final_eval;
    """

    cur.execute(
        sql,
        {
            "batch_id": batch_id,
            "int_regex": INT_REGEX,
            "ts_regex": TS_REGEX,
            "validated_at": validated_at,
        },
    )

    cur.execute(
        """
        INSERT INTO oltp.return_item (return_id, line_id, return_ts, quantity, batch_id)
        SELECT
            return_id,
            line_id,
            return_ts,
            quantity,
            batch_id
        FROM stg.return_item
        WHERE batch_id = %s
          AND status = 'VALID'
        ON CONFLICT (return_id) DO UPDATE
        SET line_id   = EXCLUDED.line_id,
            return_ts = EXCLUDED.return_ts,
            quantity  = EXCLUDED.quantity,
            batch_id  = EXCLUDED.batch_id;
        """,
        (batch_id,),
    )


def collect_batch_metrics(cur: psycopg.Cursor[Any], batch_id: int) -> dict[str, int]:
    cur.execute(
        """
        WITH combined AS (
            SELECT status FROM stg.sales_line WHERE batch_id = %s
            UNION ALL
            SELECT status FROM stg.return_item WHERE batch_id = %s
        )
        SELECT
            COUNT(*)::int AS rows_in,
            COUNT(*) FILTER (WHERE status = 'VALID')::int AS rows_valid,
            COUNT(*) FILTER (WHERE status = 'REJECTED')::int AS rows_rejected,
            COUNT(*) FILTER (WHERE status = 'DUPLICATE')::int AS rows_duplicate
        FROM combined;
        """,
        (batch_id, batch_id),
    )
    row = cur.fetchone()
    assert row is not None
    return {
        "rows_in": row[0],
        "rows_valid": row[1],
        "rows_rejected": row[2],
        "rows_duplicate": row[3],
    }


def run_validate(batch_id: int, ds: str | None = None) -> tuple[str, dict[str, int]]:
    if batch_id not in (1, 2, 3):
        raise ValueError(f"Invalid batch_id={batch_id}; expected 1, 2, or 3")

    active_ds = ds or dataset()
    validated_at = datetime.now(timezone.utc)

    with connect(active_ds) as conn:
        with conn.cursor() as cur:
            # Verify raw records exist for batch_id
            cur.execute("SELECT 1 FROM raw.pos_sales WHERE batch_id = %s LIMIT 1", (batch_id,))
            if cur.fetchone() is None:
                raise RuntimeError(f"No raw records found for batch_id={batch_id}; run 'ingest load' first.")

            # Enforce strict chronological sequence: Batch N-1 must already be validated
            if batch_id > 1:
                cur.execute("SELECT 1 FROM stg.sales_line WHERE batch_id = %s LIMIT 1", (batch_id - 1,))
                if cur.fetchone() is None:
                    raise RuntimeError(
                        f"Batch {batch_id - 1} must be validated before Batch {batch_id}."
                    )

            sync_reference_entities(cur, batch_id)
            validate_sales_batch(cur, batch_id, validated_at, fixture_mode=False)
            upsert_oltp_sales(cur, batch_id)
            validate_and_upsert_returns(cur, batch_id, validated_at)
            metrics = collect_batch_metrics(cur, batch_id)

        conn.commit()

    return active_ds, metrics

"""Unit & integration tests for DWH Star Schema, SCD Type 2, and idempotency."""

from __future__ import annotations

import hashlib
from pathlib import Path
from collections.abc import Iterator

import psycopg
import pytest

from retail.common import connect
from retail.dwh import init_dwh, load_batch

# Contract OLTP DDL (00_TEAM_CONTRACT.md Section 7.3) used inside a rolled-back tx
OLTP_DDL = """
CREATE SCHEMA IF NOT EXISTS oltp;

CREATE TABLE IF NOT EXISTS oltp.customer (
    customer_id TEXT PRIMARY KEY,
    segment     TEXT NOT NULL,
    region      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS oltp.customer_segment_history (
    customer_id  TEXT REFERENCES oltp.customer,
    segment      TEXT NOT NULL,
    effective_ts TIMESTAMPTZ NOT NULL,
    source       TEXT CHECK (source IN ('INITIAL', 'CHANGE')),
    PRIMARY KEY (customer_id, effective_ts)
);

CREATE TABLE IF NOT EXISTS oltp.product (
    product_id   TEXT PRIMARY KEY,
    category     TEXT NOT NULL,
    product_name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS oltp.store (
    store_id TEXT PRIMARY KEY,
    channel  TEXT NOT NULL CHECK (channel IN ('POS', 'ONLINE')),
    region   TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS oltp.sales_order (
    order_id    TEXT PRIMARY KEY,
    order_ts    TIMESTAMPTZ NOT NULL,
    customer_id TEXT NOT NULL REFERENCES oltp.customer,
    store_id    TEXT NOT NULL REFERENCES oltp.store,
    batch_id    SMALLINT NOT NULL
);

CREATE TABLE IF NOT EXISTS oltp.order_line (
    line_id             TEXT PRIMARY KEY,
    order_id            TEXT NOT NULL REFERENCES oltp.sales_order,
    product_id          TEXT NOT NULL REFERENCES oltp.product,
    quantity            INT NOT NULL CHECK (quantity > 0),
    unit_price_minor    BIGINT NOT NULL CHECK (unit_price_minor >= 0),
    unit_discount_minor BIGINT NOT NULL
        CHECK (unit_discount_minor >= 0 AND unit_discount_minor <= unit_price_minor),
    unit_cost_minor     BIGINT NOT NULL CHECK (unit_cost_minor >= 0),
    batch_id            SMALLINT NOT NULL
);

CREATE TABLE IF NOT EXISTS oltp.return_item (
    return_id TEXT PRIMARY KEY,
    line_id   TEXT NOT NULL REFERENCES oltp.order_line,
    return_ts TIMESTAMPTZ NOT NULL,
    quantity  INT NOT NULL CHECK (quantity > 0),
    batch_id  SMALLINT NOT NULL
);
"""


@pytest.fixture()
def tx_conn() -> Iterator[psycopg.Connection]:
    """Provide a clean, isolated transaction that always rolls back after each test."""
    conn = connect()
    try:
        init_dwh(conn=conn)
        with conn.cursor() as cur:
            cur.execute(OLTP_DDL)
            cur.execute(
                """
                TRUNCATE
                    dwh.fact_returns,
                    dwh.fact_sales,
                    dwh.dim_customer,
                    dwh.dim_product,
                    dwh.dim_store,
                    oltp.return_item,
                    oltp.order_line,
                    oltp.sales_order,
                    oltp.customer_segment_history,
                    oltp.customer,
                    oltp.product,
                    oltp.store
                RESTART IDENTITY CASCADE;
                """
            )
        yield conn
    finally:
        conn.rollback()
        conn.close()


def _seed_batch_1(conn: psycopg.Connection) -> None:
    """Seed reference data + Batch 1 sales (2025-01-01 to 2025-01-20)."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO oltp.store (store_id, channel, region) VALUES
                ('S01', 'POS', 'North'),
                ('WEB', 'ONLINE', 'National');

            INSERT INTO oltp.product (product_id, category, product_name) VALUES
                ('P001', 'Electronics', 'Headphones'),
                ('P002', 'Home', 'Kettle');

            INSERT INTO oltp.customer (customer_id, segment, region) VALUES
                ('C0000001', 'REGULAR', 'North'),
                ('C0000501', 'BUDGET',  'South');

            INSERT INTO oltp.customer_segment_history
                (customer_id, segment, effective_ts, source)
            VALUES
                ('C0000001', 'REGULAR', '1900-01-01T00:00:00Z', 'INITIAL'),
                ('C0000501', 'BUDGET',  '1900-01-01T00:00:00Z', 'INITIAL');

            -- Batch 1 orders (before 2025-01-21T00:00:00Z)
            INSERT INTO oltp.sales_order
                (order_id, order_ts, customer_id, store_id, batch_id)
            VALUES
                ('O001', '2025-01-19T12:00:00Z', 'C0000001', 'S01', 1),
                ('O002', '2025-01-20T23:59:59Z', 'C0000501', 'WEB', 1);

            INSERT INTO oltp.order_line
                (line_id, order_id, product_id, quantity,
                 unit_price_minor, unit_discount_minor, unit_cost_minor, batch_id)
            VALUES
                ('L001', 'O001', 'P001', 2, 10000, 1000, 6000, 1),
                ('L002', 'O002', 'P002', 1,  5000,    0, 3000, 1);
            """
        )


def _seed_batch_2(conn: psycopg.Connection) -> None:
    """Seed Batch 2: C0000001 -> VIP at 2025-01-21T00:00:00Z, boundary sale & cross-batch return."""
    with conn.cursor() as cur:
        cur.execute(
            """
            -- Segment change at exact Batch 2 boundary + a no-op change on C0000501
            UPDATE oltp.customer SET segment = 'VIP' WHERE customer_id = 'C0000001';

            INSERT INTO oltp.customer_segment_history
                (customer_id, segment, effective_ts, source)
            VALUES
                ('C0000001', 'VIP',    '2025-01-21T00:00:00Z', 'CHANGE'),
                ('C0000501', 'BUDGET', '2025-01-21T00:00:00Z', 'CHANGE');

            -- Exact boundary order at 2025-01-21T00:00:00Z MUST map to VIP
            INSERT INTO oltp.sales_order
                (order_id, order_ts, customer_id, store_id, batch_id)
            VALUES
                ('O003', '2025-01-21T00:00:00Z', 'C0000001', 'WEB', 2);

            INSERT INTO oltp.order_line
                (line_id, order_id, product_id, quantity,
                 unit_price_minor, unit_discount_minor, unit_cost_minor, batch_id)
            VALUES
                ('L003', 'O003', 'P001', 1, 10000, 500, 6000, 2);

            -- Cross-batch return in Batch 2 for Batch 1 sale L001 (must keep REGULAR customer_sk)
            INSERT INTO oltp.return_item (return_id, line_id, return_ts, quantity, batch_id)
            VALUES ('R001', 'L001', '2025-01-22T10:00:00Z', 1, 2);
            """
        )


def _snapshot_state(conn: psycopg.Connection) -> dict:
    """Capture counts, monetary sums, dim_customer count, and (line_id, customer_sk) MD5."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT COUNT(*), COALESCE(SUM(sales_after_discount_minor), 0),
                   COALESCE(SUM(sales_cost_minor), 0)
            FROM dwh.fact_sales;
            """
        )
        sales_agg = cur.fetchone()

        cur.execute(
            """
            SELECT COUNT(*), COALESCE(SUM(refund_minor), 0),
                   COALESCE(SUM(returned_cost_minor), 0)
            FROM dwh.fact_returns;
            """
        )
        returns_agg = cur.fetchone()

        cur.execute("SELECT COUNT(*) FROM dwh.dim_customer;")
        dim_cust_count = cur.fetchone()[0]

        cur.execute("SELECT line_id, customer_sk FROM dwh.fact_sales ORDER BY line_id;")
        pairs = "|".join(f"{r[0]}:{r[1]}" for r in cur.fetchall())
        mapping_md5 = hashlib.md5(pairs.encode("utf-8")).hexdigest()

    return {
        "sales": sales_agg,
        "returns": returns_agg,
        "dim_customer_count": dim_cust_count,
        "mapping_md5": mapping_md5,
    }


def test_scd2_boundary_and_cross_batch_returns(tx_conn: psycopg.Connection) -> None:
    """Verify AT-5: half-open SCD2, no-op skip, boundary mapping, and cross-batch return SK."""
    _seed_batch_1(tx_conn)
    load_batch(1, conn=tx_conn)

    _seed_batch_2(tx_conn)
    load_batch(2, conn=tx_conn)

    with tx_conn.cursor() as cur:
        # C0000001 has 2 versions; C0000501 had a no-op change so stays at 1 version
        cur.execute(
            """
            SELECT customer_id, COUNT(*), SUM(CASE WHEN is_current THEN 1 ELSE 0 END)
            FROM dwh.dim_customer
            GROUP BY customer_id
            ORDER BY customer_id;
            """
        )
        assert cur.fetchall() == [
            ("C0000001", 2, 1),
            ("C0000501", 1, 1),
        ]

        # Verify L001 (Batch 1) -> REGULAR, L003 (exact 2025-01-21T00:00:00Z) -> VIP
        cur.execute(
            """
            SELECT fs.line_id, dc.segment, fs.sales_after_discount_minor, fs.sales_cost_minor
            FROM dwh.fact_sales AS fs
            JOIN dwh.dim_customer AS dc ON dc.customer_sk = fs.customer_sk
            ORDER BY fs.line_id;
            """
        )
        assert cur.fetchall() == [
            ("L001", "REGULAR", 18000, 12000),
            ("L002", "BUDGET", 5000, 3000),
            ("L003", "VIP", 9500, 6000),
        ]

        # Cross-batch return R001 MUST inherit L001's original REGULAR customer_sk & prices
        cur.execute(
            """
            SELECT
                fr.return_id,
                fr.sale_batch_id,
                fr.return_batch_id,
                fr.customer_sk = fs.customer_sk AS same_sk,
                dc.segment,
                fr.refund_minor,
                fr.returned_cost_minor
            FROM dwh.fact_returns AS fr
            JOIN dwh.fact_sales AS fs ON fs.line_id = fr.line_id
            JOIN dwh.dim_customer AS dc ON dc.customer_sk = fr.customer_sk;
            """
        )
        assert cur.fetchall() == [
            ("R001", 1, 2, True, "REGULAR", 9000, 6000),
        ]


def test_batch2_rerun_idempotency(tx_conn: psycopg.Connection) -> None:
    """Verify AT-3: rerunning Batch 2 leaves counts, sums, dim_customer, and MD5 identical."""
    _seed_batch_1(tx_conn)
    load_batch(1, conn=tx_conn)

    _seed_batch_2(tx_conn)
    load_batch(2, conn=tx_conn)
    before = _snapshot_state(tx_conn)

    # Rerun Batch 2
    load_batch(2, conn=tx_conn)
    after = _snapshot_state(tx_conn)

    assert before == after


def test_db_rejects_overlapping_scd2(tx_conn: psycopg.Connection) -> None:
    """Verify excl_dim_customer_no_overlap prevents overlapping intervals at DB level."""
    with tx_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO dwh.dim_customer
                (customer_id, segment, region, valid_from, valid_to, is_current)
            VALUES
                ('C_OVL', 'REGULAR', 'North',
                 '1900-01-01T00:00:00Z', '2025-01-21T00:00:00Z', false);
            """
        )
        with pytest.raises(psycopg.errors.ExclusionViolation):
            cur.execute(
                """
                INSERT INTO dwh.dim_customer
                    (customer_id, segment, region, valid_from, valid_to, is_current)
                VALUES
                    ('C_OVL', 'VIP', 'North',
                     '2025-01-20T00:00:00Z', '9999-12-31T00:00:00Z', true);
                """
            )


def test_batch_order_guard(tx_conn: psycopg.Connection) -> None:
    """Verify loading Batch 2 without Batch 1 is rejected."""
    with pytest.raises(RuntimeError, match="previous batch 1"):
        load_batch(2, conn=tx_conn)


QUERIES_DIR = Path(__file__).resolve().parents[2] / "sql" / "queries"


def _run_sql_file_statements(conn: psycopg.Connection, path: Path) -> list[list[tuple]]:
    """Execute all SELECT statements in a .sql file and return each result set."""
    non_comment_lines = [
        ln
        for ln in path.read_text(encoding="utf-8").splitlines()
        if not ln.lstrip().startswith("--")
    ]
    cleaned_sql = "\n".join(non_comment_lines)
    statements = [s.strip() for s in cleaned_sql.split(";") if s.strip()]
    results: list[list[tuple]] = []
    with conn.cursor() as cur:
        for stmt in statements:
            cur.execute(stmt)
            results.append(cur.fetchall())
    return results

def test_analytical_queries_q1_to_q4(tx_conn: psycopg.Connection) -> None:
    """Verify q1..q4 return exact BIGINT financial metrics on the fixture."""
    _seed_batch_1(tx_conn)
    load_batch(1, conn=tx_conn)
    _seed_batch_2(tx_conn)
    load_batch(2, conn=tx_conn)

    # q1: POS = L001 (18000 - 9000 refund = 9000 net, cost 12000 - 6000 = 6000, profit 3000)
    #     ONLINE = L002 (5000) + L003 (9500) = 14500 net, cost 9000, profit 5500
    q1_channel, q1_category = _run_sql_file_statements(
        tx_conn, QUERIES_DIR / "q1_net_sales_profit.sql"
    )
    assert [(r[0], r[7], r[9]) for r in q1_channel] == [
        ("ONLINE", 14500, 5500),
        ("POS", 9000, 3000),
    ]
    assert [(r[0], r[7], r[9]) for r in q1_category] == [
        ("Electronics", 18500, 6500),
        ("Home", 5000, 2000),
    ]

    # q2: R001 is cross-batch (sale_batch_id=1, return_batch_id=2, refund=9000)
    q2_matrix, q2_compare = _run_sql_file_statements(
        tx_conn, QUERIES_DIR / "q2_return_period_attribution.sql"
    )
    assert q2_matrix == [(1, 2, True, 1, 1, 9000, 6000)]
    # Batch 1: sales=23000, return_period refund=0 (net=23000), sale_period refund=9000 (net=14000)
    # Batch 2: sales=9500,  return_period refund=9000 (net=500), sale_period refund=0 (net=9500)
    assert [(r[0], r[3], r[5]) for r in q2_compare] == [
        (1, 23000, 14000),
        (2, 500, 9500),
        (3, 0, 0),
    ]

    # q3: Batch 1 POS Electronics sold 2 units, 1 returned (in Batch 2) -> rate 0.500000
    (q3_rows,) = _run_sql_file_statements(
        tx_conn, QUERIES_DIR / "q3_return_rate_by_order_group.sql"
    )
    pos_b1 = [r for r in q3_rows if r[0] == 1 and r[1] == "POS"][0]
    assert (pos_b1[4], pos_b1[5], float(pos_b1[6])) == (1, 2, 0.5)

    # q4: Changed customer C0000001 -> before 2025-01-21 is REGULAR, >= 2025-01-21 is VIP;
    #     cross-batch return R001 stays under REGULAR (is_current=False)
    _, q4_changed_sales, q4_changed_returns = _run_sql_file_statements(
        tx_conn, QUERIES_DIR / "q4_sales_by_customer_version.sql"
    )
    assert q4_changed_sales == [
        ("1_BEFORE_2025-01-21", "REGULAR", 1, 18000),
        ("2_ON_OR_AFTER_2025-01-21", "VIP", 1, 9500),
    ]
    assert q4_changed_returns == [(1, 2, "REGULAR", False, 1, 9000)]


def test_mid_load_failure_rolls_back_atomically(tx_conn: psycopg.Connection) -> None:
    """Verify a mid-batch error rolls back all dimension and fact changes."""
    _seed_batch_1(tx_conn)
    load_batch(1, conn=tx_conn)
    before = _snapshot_state(tx_conn)

    _seed_batch_2(tx_conn)
    # Inject a broken Batch 2 order timestamp before 1900-01-01 so SCD2 lookup fails
    with tx_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO oltp.sales_order
                (order_id, order_ts, customer_id, store_id, batch_id)
            VALUES ('O_BAD', '1899-01-01T00:00:00Z', 'C0000001', 'S01', 2);
            INSERT INTO oltp.order_line
                (line_id, order_id, product_id, quantity,
                 unit_price_minor, unit_discount_minor, unit_cost_minor, batch_id)
            VALUES ('L_BAD', 'O_BAD', 'P001', 1, 1000, 0, 500, 2);
            """
        )

    # Run inside a PostgreSQL savepoint to mirror load_batch()'s single-tx rollback
    with pytest.raises(ValueError, match="Temporal SCD2 lookup failed"):
        with tx_conn.transaction():
            load_batch(2, conn=tx_conn)

    # Neither the new VIP version in dim_customer nor any Batch 2 fact rows should persist
    after = _snapshot_state(tx_conn)
    assert before == after

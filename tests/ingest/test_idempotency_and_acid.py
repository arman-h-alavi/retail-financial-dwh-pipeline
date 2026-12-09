from __future__ import annotations

import psycopg
import pytest

from retail.common.db import connect
from retail.ingest import validator
from retail.ingest.__main__ import main


@pytest.mark.integration
def test_idempotency_order_and_acid(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATASET", "dev")

    with connect("dev") as conn:
        with conn.cursor() as cur:
            cur.execute("DROP SCHEMA IF EXISTS raw, stg, oltp CASCADE;")
            cur.execute("TRUNCATE TABLE ops.file_load;")

    assert main(["init"]) == 0
    assert main(["load", "--batch", "1"]) == 0
    assert main(["load", "--batch", "2"]) == 0

    # Out-of-order validation (Batch 2 before Batch 1) must fail cleanly
    assert main(["validate", "--batch", "2"]) == 1

    # Atomicity test: inject failure midway through validate --batch 1 and confirm full rollback
    def boom(*args, **kwargs):
        raise RuntimeError("Simulated mid-transaction crash")

    monkeypatch.setattr(validator, "validate_and_upsert_returns", boom)
    assert main(["validate", "--batch", "1"]) == 1

    with connect("dev") as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM stg.sales_line;")
            assert cur.fetchone()[0] == 0
            cur.execute("SELECT COUNT(*) FROM oltp.order_line;")
            assert cur.fetchone()[0] == 0

    monkeypatch.undo()
    monkeypatch.setenv("DATASET", "dev")

    # Complete clean Batches 1 -> 2 -> 3
    for b in (1, 2, 3):
        if b == 3:
            assert main(["load", "--batch", "3"]) == 0
        assert main(["validate", "--batch", str(b)]) == 0

    def snapshot_metrics() -> tuple[int, int, int]:
        with connect("dev") as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        COUNT(*)::int,
                        COALESCE(SUM(quantity * (unit_price_minor - unit_discount_minor)), 0)::bigint,
                        (SELECT COUNT(*)::int FROM oltp.customer_segment_history)
                    FROM oltp.order_line;
                    """
                )
                return cur.fetchone()

    before = snapshot_metrics()

    # Re-run load and validate for Batch 2 -> zero change in row counts, net revenue, or SCD history
    assert main(["load", "--batch", "2"]) == 0
    assert main(["validate", "--batch", "2"]) == 0
    assert snapshot_metrics() == before

    # Consistency & Raw Immutability checks
    with connect("dev") as conn:
        with conn.cursor() as cur:
            with pytest.raises(psycopg.errors.CheckViolation):
                cur.execute(
                    """
                    INSERT INTO oltp.order_line
                    VALUES ('BAD_CHK', 'O0000001', 'P0001', 0, 100, 0, 50, 1);
                    """
                )
        conn.rollback()

        with conn.cursor() as cur:
            with pytest.raises(psycopg.errors.RaiseException):
                cur.execute("UPDATE raw.pos_sales SET quantity = '999' WHERE row_num = 1;")
        conn.rollback()

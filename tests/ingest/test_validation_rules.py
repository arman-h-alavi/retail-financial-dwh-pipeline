from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest

from retail.common.db import connect
from retail.ingest.__main__ import main
from retail.ingest.validator import upsert_oltp_sales, validate_and_upsert_returns, validate_sales_batch


@pytest.mark.integration
def test_all_sales_and_return_rejection_codes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATASET", "dev")
    with connect("fixture") as conn:
        with conn.cursor() as cur:
            cur.execute("DROP SCHEMA IF EXISTS raw, stg, oltp CASCADE;")
    assert main(["init"]) == 0  # initializes active DATASET; reset fixture schema directly below

    now = datetime.now(timezone.utc)
    with connect("fixture") as conn:
        with conn.cursor() as cur:
            cur.execute("DROP SCHEMA IF EXISTS raw, stg, oltp CASCADE;")
            for sql_file in ("sql/10_raw.sql", "sql/11_stg.sql", "sql/12_oltp.sql"):
                with open(sql_file, encoding="utf-8") as f:
                    cur.execute(f.read())

            cur.execute("INSERT INTO oltp.customer VALUES ('C1', 'REGULAR', 'NORTH');")
            cur.execute("INSERT INTO oltp.product VALUES ('P1', 'TECH', 'Mouse');")
            cur.execute("INSERT INTO oltp.store VALUES ('S01', 'POS', 'NORTH'), ('WEB', 'ONLINE', 'ALL');")

            sales_rows = [
                # Valid baseline row
                (1, "f.csv", 1, "L1", "O1", "2025-01-05T10:00:00Z", "C1", "P1", "S01", "2", "1000", "100", "500"),
                # Duplicate line_id
                (1, "f.csv", 2, "L1", "O1", "2025-01-05T10:00:00Z", "C1", "P1", "S01", "2", "1000", "100", "500"),
                # NULL_REQUIRED_FIELD
                (1, "f.csv", 3, "L2", "O2", "2025-01-05T10:00:00Z", "", "P1", "S01", "1", "1000", "0", "500"),
                # INVALID_TYPE
                (1, "f.csv", 4, "L3", "O3", "not-a-date", "C1", "P1", "S01", "1", "1000", "0", "500"),
                # NON_POSITIVE_QUANTITY
                (1, "f.csv", 5, "L4", "O4", "2025-01-05T10:00:00Z", "C1", "P1", "S01", "0", "1000", "0", "500"),
                # INVALID_AMOUNT (discount > price)
                (1, "f.csv", 6, "L5", "O5", "2025-01-05T10:00:00Z", "C1", "P1", "S01", "1", "1000", "1200", "500"),
                # UNKNOWN_CUSTOMER
                (1, "f.csv", 7, "L6", "O6", "2025-01-05T10:00:00Z", "C_NO", "P1", "S01", "1", "1000", "0", "500"),
                # UNKNOWN_PRODUCT
                (1, "f.csv", 8, "L7", "O7", "2025-01-05T10:00:00Z", "C1", "P_NO", "S01", "1", "1000", "0", "500"),
                # UNKNOWN_STORE
                (1, "f.csv", 9, "L8", "O8", "2025-01-05T10:00:00Z", "C1", "P1", "S_NO", "1", "1000", "0", "500"),
                # CHANNEL_MISMATCH (WEB store inside pos_sales)
                (1, "f.csv", 10, "L9", "O9", "2025-01-05T10:00:00Z", "C1", "P1", "WEB", "1", "1000", "0", "500"),
                # INCONSISTENT_ORDER (two lines in O10 with different order_ts)
                (1, "f.csv", 11, "L10", "O10", "2025-01-05T10:00:00Z", "C1", "P1", "S01", "1", "1000", "0", "500"),
                (1, "f.csv", 12, "L11", "O10", "2025-01-05T11:00:00Z", "C1", "P1", "S01", "1", "1000", "0", "500"),
            ]
            cur.executemany(
                """
                INSERT INTO raw.pos_sales (
                    batch_id, source_file, row_num, line_id, order_id, order_ts,
                    customer_id, product_id, store_id, quantity,
                    unit_price_minor, unit_discount_minor, unit_cost_minor
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s);
                """,
                sales_rows,
            )

            # CHANNEL_MISMATCH from the online side (POS store S01 inside raw.online_sales)
            online_mismatch_payload = json.dumps(
                {
                    "line_id": "L12",
                    "order_id": "O11",
                    "order_ts": "2025-01-05T10:00:00Z",
                    "customer_id": "C1",
                    "product_id": "P1",
                    "store_id": "S01",
                    "quantity": 1,
                    "unit_price_minor": 1000,
                    "unit_discount_minor": 0,
                    "unit_cost_minor": 500,
                }
            )
            cur.execute(
                "INSERT INTO raw.online_sales (batch_id, source_file, row_num, raw_line) VALUES (1, 'on.jsonl', 1, %s);",
                (online_mismatch_payload,),
            )

            validate_sales_batch(cur, 1, now, fixture_mode=False)
            upsert_oltp_sales(cur, 1)

            cur.execute(
                """
                SELECT row_num, status, reject_reason
                FROM stg.sales_line
                WHERE batch_id = 1 AND source_file = 'f.csv'
                ORDER BY row_num;
                """
            )
            sales_res = {r[0]: (r[1], r[2]) for r in cur.fetchall()}
            assert sales_res[1] == ("VALID", None)
            assert sales_res[2] == ("DUPLICATE", "DUPLICATE_LINE_ID")
            assert sales_res[3] == ("REJECTED", "NULL_REQUIRED_FIELD")
            assert sales_res[4] == ("REJECTED", "INVALID_TYPE")
            assert sales_res[5] == ("REJECTED", "NON_POSITIVE_QUANTITY")
            assert sales_res[6] == ("REJECTED", "INVALID_AMOUNT")
            assert sales_res[7] == ("REJECTED", "UNKNOWN_CUSTOMER")
            assert sales_res[8] == ("REJECTED", "UNKNOWN_PRODUCT")
            assert sales_res[9] == ("REJECTED", "UNKNOWN_STORE")
            assert sales_res[10] == ("REJECTED", "CHANNEL_MISMATCH")
            assert sales_res[11] == ("REJECTED", "INCONSISTENT_ORDER")
            assert sales_res[12] == ("REJECTED", "INCONSISTENT_ORDER")

            cur.execute(
                """
                SELECT status, reject_reason
                FROM stg.sales_line
                WHERE batch_id = 1 AND source_file = 'on.jsonl';
                """
            )
            assert cur.fetchone() == ("REJECTED", "CHANNEL_MISMATCH")

            return_rows = [
                (1, "r.csv", 1, "R1", "L1", "2025-01-06T10:00:00Z", "1"),   # VALID (1 of 2 sold)
                (1, "r.csv", 2, "R1", "L1", "2025-01-06T10:00:00Z", "1"),   # DUPLICATE_RETURN_ID
                (1, "r.csv", 3, "R2", "L1", "2025-01-06T10:00:00Z", ""),    # NULL_REQUIRED_FIELD
                (1, "r.csv", 4, "R3", "L1", "bad-ts", "1"),                 # INVALID_TYPE
                (1, "r.csv", 5, "R4", "L1", "2025-01-06T10:00:00Z", "-1"),  # NON_POSITIVE_QUANTITY
                (1, "r.csv", 6, "R5", "L_NO", "2025-01-06T10:00:00Z", "1"), # ORPHAN_RETURN
                (1, "r.csv", 7, "R6", "L1", "2025-01-04T10:00:00Z", "1"),   # RETURN_BEFORE_SALE
                (1, "r.csv", 8, "R7", "L1", "2025-01-06T12:00:00Z", "2"),   # RETURN_QTY_EXCEEDS_SOLD (1+2 > 2)
            ]
            cur.executemany(
                "INSERT INTO raw.returns (batch_id, source_file, row_num, return_id, line_id, return_ts, quantity) VALUES (%s,%s,%s,%s,%s,%s,%s);",
                return_rows,
            )
            validate_and_upsert_returns(cur, 1, now)

            cur.execute("SELECT row_num, status, reject_reason FROM stg.return_item WHERE batch_id = 1 ORDER BY row_num;")
            ret_res = {r[0]: (r[1], r[2]) for r in cur.fetchall()}
            assert ret_res[1] == ("VALID", None)
            assert ret_res[2] == ("DUPLICATE", "DUPLICATE_RETURN_ID")
            assert ret_res[3] == ("REJECTED", "NULL_REQUIRED_FIELD")
            assert ret_res[4] == ("REJECTED", "INVALID_TYPE")
            assert ret_res[5] == ("REJECTED", "NON_POSITIVE_QUANTITY")
            assert ret_res[6] == ("REJECTED", "ORPHAN_RETURN")
            assert ret_res[7] == ("REJECTED", "RETURN_BEFORE_SALE")
            assert ret_res[8] == ("REJECTED", "RETURN_QTY_EXCEEDS_SOLD")

from __future__ import annotations

import pytest

from retail.common.db import connect
from retail.ingest.__main__ import main


@pytest.mark.integration
def test_dev_end_to_end_manifest_counts(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATASET", "dev")

    with connect("dev") as conn:
        with conn.cursor() as cur:
            cur.execute("DROP SCHEMA IF EXISTS raw, stg, oltp CASCADE;")
            cur.execute("TRUNCATE TABLE ops.file_load;")

    assert main(["init"]) == 0
    for batch_id in (1, 2, 3):
        assert main(["load", "--batch", str(batch_id)]) == 0
        assert main(["validate", "--batch", str(batch_id)]) == 0

    with connect("dev") as conn:
        with conn.cursor() as cur:
            # Verify raw per-batch counts against dev MANIFEST
            expected_raw = {
                ("pos_batch_01.csv.gz", 1982),
                ("online_batch_01.jsonl.gz", 1351),
                ("returns_batch_01.csv.gz", 172),
                ("pos_batch_02.csv.gz", 2025),
                ("online_batch_02.jsonl.gz", 1308),
                ("returns_batch_02.csv.gz", 226),
                ("pos_batch_03.csv.gz", 1950),
                ("online_batch_03.jsonl.gz", 1384),
                ("returns_batch_03.csv.gz", 202),
            }
            cur.execute("SELECT source_file, row_count FROM ops.file_load WHERE batch_id IS NOT NULL;")
            assert set(cur.fetchall()) == expected_raw

            # Verify zero rejected and zero duplicate rows in clean dev dataset
            cur.execute("SELECT COUNT(*) FROM stg.sales_line WHERE status <> 'VALID';")
            assert cur.fetchone()[0] == 0
            cur.execute("SELECT COUNT(*) FROM stg.return_item WHERE status <> 'VALID';")
            assert cur.fetchone()[0] == 0

            # Verify OLTP entity counts match Manifest
            expected_oltp = {
                "oltp.order_line": 10000,
                "oltp.sales_order": 4998,
                "oltp.return_item": 600,
                "oltp.customer": 2000,
                "oltp.product": 200,
                "oltp.store": 9,
                "oltp.customer_segment_history": 2500,
            }
            for table, expected_cnt in expected_oltp.items():
                cur.execute(f"SELECT COUNT(*) FROM {table};")
                assert cur.fetchone()[0] == expected_cnt, f"Count mismatch on {table}"

            # Verify VIP transitions happened at Batch 2 (500 customers)
            cur.execute("SELECT COUNT(*) FROM oltp.customer WHERE segment = 'VIP';")
            assert cur.fetchone()[0] == 500

from __future__ import annotations

import pytest

from retail.common.db import connect
from retail.ingest.__main__ import main


@pytest.mark.integration
def test_quality_fixture_isolated(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATASET", "dev")
    assert main(["fixture"]) == 0

    with connect("fixture") as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT status, reject_reason
                FROM stg.sales_line
                WHERE batch_id = 0
                ORDER BY row_num;
                """
            )
            rows = cur.fetchall()
            assert rows == [
                ("VALID", None),
                ("DUPLICATE", "DUPLICATE_LINE_ID"),
                ("REJECTED", "NON_POSITIVE_QUANTITY"),
                ("REJECTED", "UNKNOWN_PRODUCT"),
                ("REJECTED", "NULL_REQUIRED_FIELD"),
            ]

    # Ensure fixture never touches retail_dev (even if retail_dev is uninitialized)
    with connect("dev") as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('raw.online_sales');")
            if cur.fetchone()[0] is not None:
                cur.execute("SELECT COUNT(*) FROM raw.online_sales WHERE source_file = 'quality_fixture.jsonl';")
                assert cur.fetchone()[0] == 0

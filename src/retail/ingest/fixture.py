from __future__ import annotations

import time
from datetime import datetime, timezone
from pathlib import Path

from retail.common.config import data_dir, dataset
from retail.common.db import connect
from retail.common.summary import emit_summary
from retail.ingest.loader import copy_jsonl_file, load_reference_files, parse_manifest
from retail.ingest.validator import (
    collect_batch_metrics,
    sync_reference_entities,
    upsert_oltp_sales,
    validate_sales_batch,
)

SQL_DIR = Path(__file__).resolve().parents[3] / "sql"


def run_fixture(ds: str | None = None) -> dict[str, int]:
    """Execute quality_fixture.jsonl in isolated retail_fixture DB and verify 1 VALID / 1 DUP / 3 REJECTED."""
    t0 = time.perf_counter()
    active_ds = ds or dataset()
    base_dir = data_dir(active_ds)
    fixture_file = base_dir / "quality_fixture.jsonl"
    if not fixture_file.exists():
        raise FileNotFoundError(f"quality_fixture.jsonl not found at {fixture_file}")

    manifest_path = base_dir / "MANIFEST.json"
    checksums, _ = parse_manifest(manifest_path) if manifest_path.exists() else ({}, {})
    now_utc = datetime.now(timezone.utc)

    with connect("fixture") as conn:
        if conn.info.dbname != "retail_fixture":
            raise RuntimeError(f"Safety abort: expected database 'retail_fixture', got '{conn.info.dbname}'")

        with conn.cursor() as cur:
            cur.execute("DROP SCHEMA IF EXISTS raw, stg, oltp CASCADE;")
            cur.execute("CREATE SCHEMA IF NOT EXISTS ops;")
            for sql_name in ("00_common.sql", "10_raw.sql", "11_stg.sql", "12_oltp.sql"):
                cur.execute((SQL_DIR / sql_name).read_text(encoding="utf-8"))
            cur.execute("TRUNCATE TABLE IF EXISTS ops.file_load;")

            load_reference_files(cur, base_dir, checksums, now_utc)
            sync_reference_entities(cur, batch_id=0)

            copy_jsonl_file(cur, fixture_file, batch_id=0, loaded_at=now_utc)
            validate_sales_batch(cur, batch_id=0, validated_at=now_utc, fixture_mode=True)
            upsert_oltp_sales(cur, batch_id=0)

            metrics = collect_batch_metrics(cur, batch_id=0)

            cur.execute(
                """
                SELECT line_id, status, reject_reason
                FROM stg.sales_line
                WHERE batch_id = 0
                ORDER BY row_num;
                """
            )
            rows = cur.fetchall()

        conn.commit()

    expected_summary = {"rows_in": 5, "rows_valid": 1, "rows_rejected": 3, "rows_duplicate": 1}
    if metrics != expected_summary:
        raise AssertionError(f"Fixture summary mismatch: expected {expected_summary}, got {metrics}; rows={rows}")

    reasons_by_line = {line_id: (status, reason) for line_id, status, reason in rows}
    expected_bad = {
        "BAD1": ("REJECTED", "NON_POSITIVE_QUANTITY"),
        "BAD2": ("REJECTED", "UNKNOWN_PRODUCT"),
        "BAD3": ("REJECTED", "NULL_REQUIRED_FIELD"),
    }
    for bad_id, expected_pair in expected_bad.items():
        if reasons_by_line.get(bad_id) != expected_pair:
            raise AssertionError(f"Fixture row {bad_id} expected {expected_pair}, got {reasons_by_line.get(bad_id)}")

    duration_s = round(time.perf_counter() - t0, 3)
    emit_summary(
        "fixture",
        0,
        dataset=active_ds,
        status="SUCCESS",
        rows_in=metrics["rows_in"],
        rows_valid=metrics["rows_valid"],
        rows_rejected=metrics["rows_rejected"],
        rows_duplicate=metrics["rows_duplicate"],
        duration_s=duration_s,
    )

    return metrics

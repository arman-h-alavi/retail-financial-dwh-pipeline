from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

from retail.common.config import dataset
from retail.common.db import connect
from retail.common.summary import emit_summary
from retail.ingest.fixture import run_fixture
from retail.ingest.loader import run_load
from retail.ingest.validator import run_validate

SQL_DIR = Path(__file__).resolve().parents[3] / "sql"


def run_init(ds: str | None = None) -> str:
    active_ds = ds or dataset()
    with connect(active_ds) as conn, conn.cursor() as cur:
        for sql_file in ("10_raw.sql", "11_stg.sql", "12_oltp.sql"):
            cur.execute((SQL_DIR / sql_file).read_text(encoding="utf-8"))
        conn.commit()
    return active_ds


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m retail.ingest")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init", help="Create raw, stg, and oltp schemas and tables")

    p_load = sub.add_parser("load", help="Verify manifest and load batch files into raw")
    p_load.add_argument("--batch", type=int, required=True, choices=[1, 2, 3])

    p_val = sub.add_parser("validate", help="Validate raw batch into stg and upsert valid records to oltp")
    p_val.add_argument("--batch", type=int, required=True, choices=[1, 2, 3])

    sub.add_parser("fixture", help="Run isolated quality fixture test in retail_fixture")

    args = parser.parse_args(argv)
    t0 = time.perf_counter()

    try:
        if args.command == "init":
            active_ds = run_init()
            elapsed = round(time.perf_counter() - t0, 3)
            emit_summary(
                "init",
                None,
                dataset=active_ds,
                status="SUCCESS",
                rows_in=0,
                rows_valid=0,
                rows_rejected=0,
                rows_duplicate=0,
                duration_s=elapsed,
            )
            return 0

        if args.command == "load":
            active_ds, rows_in = run_load(args.batch)
            elapsed = round(time.perf_counter() - t0, 3)
            emit_summary(
                "ingest",
                args.batch,
                dataset=active_ds,
                status="SUCCESS",
                rows_in=rows_in,
                rows_valid=rows_in,
                rows_rejected=0,
                rows_duplicate=0,
                duration_s=elapsed,
            )
            return 0

        if args.command == "validate":
            active_ds, metrics = run_validate(args.batch)
            elapsed = round(time.perf_counter() - t0, 3)
            emit_summary(
                "validate",
                args.batch,
                dataset=active_ds,
                status="SUCCESS",
                rows_in=metrics.get("rows_in", 0),
                rows_valid=metrics.get("rows_valid", 0),
                rows_rejected=metrics.get("rows_rejected", 0),
                rows_duplicate=metrics.get("rows_duplicate", 0),
                duration_s=elapsed,
            )
            return 0

        if args.command == "fixture":
            active_ds, metrics = run_fixture()
            elapsed = round(time.perf_counter() - t0, 3)
            emit_summary(
                "fixture",
                0,
                dataset=active_ds,
                status="SUCCESS",
                rows_in=metrics.get("rows_in", 0),
                rows_valid=metrics.get("rows_valid", 0),
                rows_rejected=metrics.get("rows_rejected", 0),
                rows_duplicate=metrics.get("rows_duplicate", 0),
                duration_s=elapsed,
            )
            return 0

        return 2
    except Exception as exc:
        print(f"[retail.ingest {args.command}] ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

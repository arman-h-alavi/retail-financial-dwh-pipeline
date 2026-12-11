"""Independent reconciliation runner: raw.* vs dwh.* (contract 8.2).

Reads sql/recon/01_compare.sql, executes it for batches 1..N, prints a
human-readable table, then emits ONE single-line JSON summary via
retail.common.summary.emit_summary. Exits non-zero if any metric differs.
"""

from __future__ import annotations

import pathlib
from typing import Any

from retail.common.config import dataset
from retail.common.db import connect
from retail.common.summary import emit_summary

SQL_PATH = pathlib.Path(__file__).resolve().parents[3] / "sql" / "recon" / "01_compare.sql"

COLUMNS = ("level", "channel", "batch_id", "metric", "raw_value", "dwh_value", "diff")


def _fmt(value: Any) -> str:
    if value is None:
        return "-"
    return f"{value:,}" if isinstance(value, int) else str(value)


def print_table(rows: list[tuple[Any, ...]]) -> None:
    headers = ("LEVEL", "CHANNEL", "BATCH", "METRIC", "RAW", "DWH", "DIFF")
    body = [[_fmt(v) for v in row] for row in rows]
    widths = [len(h) for h in headers]
    for line in body:
        for i, cell in enumerate(line):
            widths[i] = max(widths[i], len(cell))

    def render(cells: list[str]) -> str:
        return " | ".join(c.ljust(widths[i]) for i, c in enumerate(cells))

    print(render(list(headers)))
    print("-+-".join("-" * w for w in widths))
    for line in body:
        print(render(line))


def run_reconciliation(batch_id: int = 1, ds: str | None = None) -> list[tuple[Any, ...]]:
    """Compare raw vs dwh for batches 1..batch_id. Raises SystemExit(1) on any diff."""
    if batch_id < 1:
        raise ValueError(f"batch_id must be >= 1; got {batch_id}")

    active_ds = ds or dataset()
    sql = SQL_PATH.read_text(encoding="utf-8")

    with connect(active_ds) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, {"batch_id": batch_id})
            rows = cur.fetchall()

    if not rows:
        raise RuntimeError("Reconciliation query returned no rows — is the warehouse loaded?")

    print_table(rows)

    checks = len(rows)
    mismatches = [r for r in rows if r[6] != 0]
    total_abs_diff = sum(abs(int(r[6])) for r in rows)
    total_rows = sum(int(r[4]) for r in rows if r[0] == "TOTAL")

    emit_summary(
        "reconcile",
        batch_id,
        checks=checks,
        mismatches=len(mismatches),
        total_abs_diff_minor=total_abs_diff,
        total_raw_minor=total_rows,
    )

    if mismatches:
        print("\nMISMATCHES:")
        for r in mismatches:
            print(f"  {r[0]} / {r[1]} / batch={r[2]} / {r[3]}: raw={r[4]:,} dwh={r[5]:,} diff={r[6]:,}")
        raise SystemExit(1)

    return rows

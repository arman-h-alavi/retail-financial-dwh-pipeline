"""Independent reconciliation runner: raw.* vs dwh.* (contract 8.2).

Reads sql/recon/01_compare.sql, executes it for batches 1..N, persists every
check into ops.reconciliation_result, prints a human-readable table, then emits
ONE single-line JSON summary via retail.common.summary.emit_summary as the very
last stdout line. Exits non-zero if any metric differs.
"""

from __future__ import annotations

import pathlib
import sys
from datetime import datetime, timezone
from typing import Any

from retail.common.config import dataset
from retail.common.db import connect
from retail.common.summary import emit_summary

SQL_PATH = pathlib.Path(__file__).resolve().parents[3] / "sql" / "recon" / "01_compare.sql"

COLUMNS = ("level", "channel", "batch_id", "metric", "raw_value", "dwh_value", "diff")

INSERT_SQL = """
    INSERT INTO ops.reconciliation_result (
        run_ts, up_to_batch, level, level_value, metric,
        source_value, dwh_value, diff, passed
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
"""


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


def _level_value(level: str, channel: Any, batch_id: Any) -> str:
    if level == "TOTAL":
        return "ALL"
    if level == "CHANNEL":
        return str(channel)
    return str(batch_id)


def run_reconciliation(batch_id: int = 1, ds: str | None = None) -> list[tuple[Any, ...]]:
    """Compare raw vs dwh for batches 1..batch_id and persist results to ops."""
    if batch_id < 1:
        raise ValueError(f"batch_id must be >= 1; got {batch_id}")

    active_ds = ds or dataset()
    sql = SQL_PATH.read_text(encoding="utf-8")
    run_ts = datetime.now(timezone.utc)

    with connect(active_ds) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, {"batch_id": batch_id})
            rows = cur.fetchall()

            if not rows:
                raise RuntimeError(
                    "Reconciliation query returned no rows — is the warehouse loaded?"
                )

            params = []
            for level, channel, b_id, metric, raw_value, dwh_value, diff in rows:
                lvl = str(level).upper().strip()
                src_val = int(raw_value) if raw_value is not None else 0
                dwh_val = int(dwh_value) if dwh_value is not None else 0
                diff_val = int(diff) if diff is not None else 0
                params.append(
                    (
                        run_ts,
                        batch_id,
                        lvl,
                        _level_value(lvl, channel, b_id),
                        str(metric),
                        src_val,
                        dwh_val,
                        diff_val,
                        diff_val == 0,
                    )
                )
            cur.executemany(INSERT_SQL, params)
        conn.commit()

    print_table(rows)

    checks = len(rows)
    mismatches = [r for r in rows if int(r[6]) != 0]
    total_abs_diff = sum(abs(int(r[6])) for r in rows)
    total_raw_minor = sum(int(r[4]) for r in rows if r[0] == "TOTAL")

    # Mismatch details go to stderr BEFORE the summary, so the last stdout
    # line stays valid JSON for retail.ops.run_stage.
    if mismatches:
        print("MISMATCHES:", file=sys.stderr)
        for r in mismatches:
            print(
                f"  {r[0]} / {r[1]} / batch={r[2]} / {r[3]}: "
                f"raw={int(r[4]):,} dwh={int(r[5]):,} diff={int(r[6]):,}",
                file=sys.stderr,
            )

    emit_summary(
        "reconcile",
        batch_id,
        status="FAILED" if mismatches else "SUCCESS",
        checks=checks,
        mismatches=len(mismatches),
        total_abs_diff_minor=total_abs_diff,
        total_raw_minor=total_raw_minor,
    )

    if mismatches:
        raise SystemExit(1)

    return rows

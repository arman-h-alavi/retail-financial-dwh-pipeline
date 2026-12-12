"""Tests for the independent SQL reconciliation (P4, task #21).

The suite skips when the warehouse is not loaded, because reconciliation
compares raw.* against dwh.* and needs both sides populated.
"""

from __future__ import annotations

import pytest

from retail.common.config import dataset
from retail.common.db import connect
from retail.recon.runner import COLUMNS, run_reconciliation


def _warehouse_loaded() -> bool:
    try:
        with connect(dataset()) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT to_regclass('dwh.fact_sales')")
                if cur.fetchone()[0] is None:
                    return False
                cur.execute("SELECT count(*) FROM dwh.fact_sales")
                return (cur.fetchone()[0] or 0) > 0
    except Exception:
        return False


pytestmark = pytest.mark.skipif(
    not _warehouse_loaded(), reason="warehouse not loaded (raw/dwh empty)"
)


def test_recon_returns_expected_columns() -> None:
    rows = run_reconciliation(batch_id=1)
    assert rows, "reconciliation returned no rows"
    assert len(rows[0]) == len(COLUMNS)


def test_recon_levels_are_known() -> None:
    rows = run_reconciliation(batch_id=1)
    levels = {r[0] for r in rows}
    assert levels <= {"TOTAL", "CHANNEL", "BATCH"}
    assert "TOTAL" in levels


def test_recon_has_no_mismatches() -> None:
    rows = run_reconciliation(batch_id=1)
    mismatches = [r for r in rows if r[6] != 0]
    assert mismatches == [], f"{len(mismatches)} metric(s) differ between raw and dwh"


def test_recon_total_abs_diff_is_zero() -> None:
    rows = run_reconciliation(batch_id=1)
    assert sum(abs(int(r[6])) for r in rows) == 0


def test_recon_check_count_is_stable() -> None:
    rows = run_reconciliation(batch_id=1)
    assert len(rows) == 40


def test_recon_rejects_invalid_batch() -> None:
    with pytest.raises(ValueError):
        run_reconciliation(batch_id=0)

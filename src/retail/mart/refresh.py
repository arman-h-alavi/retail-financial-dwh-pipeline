"""Mart layer: init (create materialized views) and refresh (repopulate)."""

from __future__ import annotations

import logging
import time
from pathlib import Path

import psycopg

from retail.common.config import dataset
from retail.common.db import connect
from retail.common.summary import emit_summary

log = logging.getLogger(__name__)

SQL_FILE = Path(__file__).resolve().parents[3] / "sql" / "40_mart.sql"

VIEWS = (
    "mart.mv_daily_sales",
    "mart.mv_store_performance",
    "mart.mv_product_performance",
    "mart.mv_returns_summary",
)


def init_mart(ds: str | None = None) -> None:
    """Create mart schema and materialized views (no data)."""
    ds = ds or dataset()
    started = time.perf_counter()
    sql = SQL_FILE.read_text(encoding="utf-8")
    with connect(ds) as conn, conn.cursor() as cur:
        cur.execute(sql)
        conn.commit()
    duration = round(time.perf_counter() - started, 3)
    log.info("mart initialized: %d materialized views", len(VIEWS))
    emit_summary("mart_init", 0, views=len(VIEWS), duration_s=duration)


def _refresh_one(conn: psycopg.Connection, view: str) -> None:
    """Refresh one view; fall back to a plain refresh if it is not populated yet."""
    with conn.cursor() as cur:
        try:
            cur.execute(f"REFRESH MATERIALIZED VIEW CONCURRENTLY {view}")
        except psycopg.errors.FeatureNotSupported:
            conn.rollback()
            log.info("%s not populated yet -> plain REFRESH", view)
            cur.execute(f"REFRESH MATERIALIZED VIEW {view}")
        conn.commit()


def refresh_mart(ds: str | None = None) -> None:
    """Refresh all materialized views and report row counts."""
    ds = ds or dataset()
    started = time.perf_counter()
    counts: dict[str, int] = {}
    with connect(ds) as conn:
        for view in VIEWS:
            _refresh_one(conn, view)
            with conn.cursor() as cur:
                cur.execute(f"SELECT count(*) FROM {view}")
                counts[view.split(".", 1)[1]] = int(cur.fetchone()[0])
    duration = round(time.perf_counter() - started, 3)
    log.info("mart refreshed: %s", counts)
    emit_summary("mart_refresh", 0, views=len(VIEWS), rows=counts, duration_s=duration)

"""Read-only KPI API + dashboard over the mart layer.

Serves exclusively through the read-only role (retail_ro) so the service can
never mutate warehouse state. All monetary values are BIGINT minor units.
"""

from __future__ import annotations

import logging
from contextlib import contextmanager
from datetime import date
from typing import Any, Iterator

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse

from retail.common.config import dataset
from retail.common.db import connect

log = logging.getLogger(__name__)

app = FastAPI(
    title="Retail Financial DWH — KPI API",
    version="1.1.0",
    description="Read-only KPI endpoints over mart.* materialized views.",
)


@contextmanager
def _cursor() -> Iterator[Any]:
    """Open a read-only connection (retail_ro) and yield a dict cursor."""
    ds = dataset()
    with connect(ds, readonly=True) as conn:
        with conn.cursor() as cur:
            yield cur


def _rows(sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    with _cursor() as cur:
        cur.execute(sql, params)
        cols = [c.name for c in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]


def _one(sql: str, params: tuple = ()) -> dict[str, Any]:
    rows = _rows(sql, params)
    if not rows:
        raise HTTPException(status_code=404, detail="no data")
    return rows[0]


def _check_range(date_from: date | None, date_to: date | None) -> None:
    if date_from and date_to and date_from > date_to:
        raise HTTPException(
            status_code=422,
            detail="date_from must be <= date_to",
        )


def _check_channel(channel: str | None) -> str | None:
    """Normalise and validate a channel filter against the warehouse."""
    if channel is None:
        return None
    value = channel.strip().upper()
    if not value:
        raise HTTPException(status_code=422, detail="channel must not be empty")
    known = {
        r["channel"]
        for r in _rows("SELECT DISTINCT channel FROM mart.mv_daily_sales")
        if r["channel"] is not None
    }
    if value not in known:
        raise HTTPException(
            status_code=422,
            detail=f"unknown channel {value!r}; expected one of {sorted(known)}",
        )
    return value


# --------------------------------------------------------------------------- #
# Health
# --------------------------------------------------------------------------- #
@app.get("/health")
def health() -> dict[str, Any]:
    db_ok = False
    last = None
    try:
        _rows("SELECT 1 AS ok")
        db_ok = True
        rows = _rows(
            "SELECT max(last_success_at) AS last_success_at "
            "FROM ops.v_last_success WHERE stage = 'reconcile'"
        )
        last = rows[0]["last_success_at"] if rows else None
    except Exception as exc:  # pragma: no cover - defensive
        log.exception("health check failed")
        raise HTTPException(status_code=503, detail=f"unhealthy: {exc}") from exc
    return {
        "status": "ok",
        "dataset": dataset(),
        "db": "ok" if db_ok else "down",
        "last_reconcile_success_at": last,
    }


# --------------------------------------------------------------------------- #
# KPI endpoints
# --------------------------------------------------------------------------- #
def _summary_where(
    date_from: date | None, date_to: date | None, channel: str | None
) -> tuple[str, list[Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if date_from:
        clauses.append("sale_date >= %s")
        params.append(date_from)
    if date_to:
        clauses.append("sale_date <= %s")
        params.append(date_to)
    if channel:
        clauses.append("channel = %s")
        params.append(channel)
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    return where, params


@app.get("/api/v1/kpi/summary")
def kpi_summary(
    date_from: date | None = None,
    date_to: date | None = None,
    channel: str | None = None,
) -> dict[str, Any]:
    _check_range(date_from, date_to)
    ch = _check_channel(channel)
    where, params = _summary_where(date_from, date_to, ch)
    return _one(
        f"""
        SELECT
            coalesce(sum(line_count), 0)::bigint       AS line_count,
            coalesce(sum(units), 0)::bigint            AS units,
            coalesce(sum(revenue_minor), 0)::bigint    AS revenue_minor,
            coalesce(sum(cost_minor), 0)::bigint       AS cost_minor,
            coalesce(sum(margin_minor), 0)::bigint     AS margin_minor,
            CASE WHEN coalesce(sum(revenue_minor), 0) = 0 THEN 0
                 ELSE round(100.0 * sum(margin_minor) / sum(revenue_minor), 2)
            END                                        AS margin_pct
        FROM mart.mv_daily_sales
        {where}
        """,
        tuple(params),
    )


@app.get("/api/v1/kpi/daily")
def kpi_daily(
    limit: int = Query(60, ge=1, le=1000),
    date_from: date | None = None,
    date_to: date | None = None,
    channel: str | None = None,
) -> list[dict[str, Any]]:
    _check_range(date_from, date_to)
    ch = _check_channel(channel)
    where, params = _summary_where(date_from, date_to, ch)
    return _rows(
        f"""
        SELECT sale_date, channel, region, category,
               line_count, units, revenue_minor, cost_minor, margin_minor
        FROM mart.mv_daily_sales
        {where}
        ORDER BY sale_date DESC, channel, region, category
        LIMIT %s
        """,
        tuple(params) + (limit,),
    )


@app.get("/api/v1/kpi/stores")
def kpi_stores(limit: int = Query(20, ge=1, le=500)) -> list[dict[str, Any]]:
    return _rows(
        """
        SELECT store_id, channel, region, line_count, units,
               revenue_minor, cost_minor, margin_minor, margin_pct
        FROM mart.mv_store_performance
        ORDER BY revenue_minor DESC, store_id
        LIMIT %s
        """,
        (limit,),
    )


@app.get("/api/v1/kpi/products")
def kpi_products(
    limit: int = Query(20, ge=1, le=500),
    category: str | None = None,
) -> list[dict[str, Any]]:
    sql = """
        SELECT product_id, product_name, category, line_count, units,
               revenue_minor, cost_minor, margin_minor
        FROM mart.mv_product_performance
        {where}
        ORDER BY revenue_minor DESC, product_id
        LIMIT %s
    """
    if category:
        return _rows(sql.format(where="WHERE category = %s"), (category, limit))
    return _rows(sql.format(where=""), (limit,))


@app.get("/api/v1/kpi/returns")
def kpi_returns(limit: int = Query(60, ge=1, le=1000)) -> list[dict[str, Any]]:
    return _rows(
        """
        SELECT return_date, channel, category, return_count,
               return_units, refund_minor, returned_cost_minor
        FROM mart.mv_returns_summary
        ORDER BY return_date DESC, channel, category
        LIMIT %s
        """,
        (limit,),
    )


@app.get("/api/v1/kpi/recon")
def kpi_recon(limit: int = Query(50, ge=1, le=500)) -> list[dict[str, Any]]:
    return _rows(
        """
        SELECT run_ts, up_to_batch, level, level_value, metric,
               source_value, dwh_value, diff, passed
        FROM ops.reconciliation_result
        ORDER BY recon_id DESC
        LIMIT %s
        """,
        (limit,),
    )


# --------------------------------------------------------------------------- #
# Dashboard (fully offline: inline SVG, no CDN, no external JS)
# --------------------------------------------------------------------------- #
def _esc(value: Any) -> str:
    return (
        str(value)
        .replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


def _money(minor: Any) -> str:
    try:
        return f"{int(minor) / 100:,.0f}"
    except (TypeError, ValueError):
        return "0"


def _bar_chart(title: str, rows: list[tuple[str, int]], unit: str = "") -> str:
    """Horizontal bar chart rendered as inline SVG (no JS)."""
    if not rows:
        return f'<div class="card"><h2>{_esc(title)}</h2><p class="muted">no data</p></div>'
    top = max(v for _, v in rows) or 1
    bar_h, gap, label_w, width = 22, 8, 130, 520
    height = len(rows) * (bar_h + gap) + 10
    parts = []
    for i, (label, value) in enumerate(rows):
        y = i * (bar_h + gap) + 5
        w = max(1, round((value / top) * (width - label_w - 90)))
        parts.append(
            f'<text x="0" y="{y + 15}" class="lbl">{_esc(label)[:20]}</text>'
            f'<rect x="{label_w}" y="{y}" width="{w}" height="{bar_h}" rx="4" fill="#38bdf8"/>'
            f'<text x="{label_w + w + 6}" y="{y + 15}" class="val">{_money(value)}{unit}</text>'
        )
    return (
        f'<div class="card"><h2>{_esc(title)}</h2>'
        f'<svg viewBox="0 0 {width} {height}" width="100%" height="{height}">'
        + "".join(parts)
        + "</svg></div>"
    )


def _line_chart(title: str, rows: list[tuple[str, int]]) -> str:
    """Simple line chart rendered as inline SVG (no JS)."""
    if not rows:
        return f'<div class="card"><h2>{_esc(title)}</h2><p class="muted">no data</p></div>'
    width, height, pad = 560, 220, 30
    top = max(v for _, v in rows) or 1
    n = len(rows)
    step = (width - 2 * pad) / max(1, n - 1)
    pts = [
        f"{pad + i * step:.1f},{height - pad - (v / top) * (height - 2 * pad):.1f}"
        for i, (_, v) in enumerate(rows)
    ]
    area = f"{pad},{height - pad} " + " ".join(pts) + f" {pad + (n - 1) * step:.1f},{height - pad}"
    first, last = rows[0][0], rows[-1][0]
    return (
        f'<div class="card"><h2>{_esc(title)}</h2>'
        f'<svg viewBox="0 0 {width} {height}" width="100%" height="{height}">'
        f'<polygon points="{area}" fill="rgba(56,189,248,.15)"/>'
        f'<polyline points="{" ".join(pts)}" fill="none" stroke="#38bdf8" stroke-width="2"/>'
        f'<text x="{pad}" y="{height - 8}" class="lbl">{_esc(first)}</text>'
        f'<text x="{width - pad}" y="{height - 8}" class="lbl" text-anchor="end">{_esc(last)}</text>'
        f'<text x="{pad}" y="16" class="val">{_money(top)}</text>'
        "</svg></div>"
    )


@app.get("/dashboard", response_class=HTMLResponse)
def dashboard() -> str:
    try:
        summary = kpi_summary()
        daily = kpi_daily(limit=30)
        stores = kpi_stores(limit=10)
        products = kpi_products(limit=10)
        returns = kpi_returns(limit=30)
        error = None
    except Exception as exc:  # pragma: no cover - defensive
        log.exception("dashboard render failed")
        summary, daily, stores, products, returns = {}, [], [], [], []
        error = str(exc)

    by_day: dict[str, int] = {}
    for r in daily:
        key = str(r["sale_date"])
        by_day[key] = by_day.get(key, 0) + int(r["revenue_minor"] or 0)
    day_rows = sorted(by_day.items())

    by_ch: dict[str, int] = {}
    for r in daily:
        by_ch[r["channel"]] = by_ch.get(r["channel"], 0) + int(r["revenue_minor"] or 0)
    ch_rows = sorted(by_ch.items(), key=lambda kv: kv[1], reverse=True)

    store_rows = [(r["store_id"], int(r["revenue_minor"] or 0)) for r in stores]
    prod_rows = [
        (r["product_name"] or r["product_id"], int(r["revenue_minor"] or 0)) for r in products
    ]

    refund_by_day: dict[str, int] = {}
    for r in returns:
        key = str(r["return_date"])
        refund_by_day[key] = refund_by_day.get(key, 0) + int(r["refund_minor"] or 0)
    refund_rows = sorted(refund_by_day.items())

    kpi_cards = "".join(
        f'<div class="kpi"><div class="v">{_esc(v)}</div><div class="l">{_esc(label)}</div></div>'
        for label, v in [
            ("Revenue", _money(summary.get("revenue_minor", 0))),
            ("Cost", _money(summary.get("cost_minor", 0))),
            ("Margin", _money(summary.get("margin_minor", 0))),
            ("Margin %", f'{summary.get("margin_pct", 0)}%'),
            ("Units", f'{int(summary.get("units", 0)):,}'),
            ("Lines", f'{int(summary.get("line_count", 0)):,}'),
        ]
    )

    banner = (
        f'<p class="err">ERROR: {_esc(error)}</p>'
        if error
        else f'<div class="sub">dataset <b>{_esc(dataset())}</b> · '
        f'revenue {_money(summary.get("revenue_minor", 0))} · '
        f'margin {summary.get("margin_pct", 0)}%</div>'
    )

    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Retail DWH — KPI Dashboard</title>
<style>
  body{{font-family:system-ui,-apple-system,sans-serif;margin:0;padding:24px;
       background:#0f172a;color:#e2e8f0}}
  h1{{font-size:20px;margin:0 0 4px}}
  .sub{{color:#94a3b8;font-size:13px;margin-bottom:18px}}
  .err{{color:#f87171;font-size:13px;margin-bottom:18px}}
  .muted{{color:#64748b;font-size:13px}}
  .grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(340px,1fr));gap:18px}}
  .card{{background:#1e293b;border:1px solid #334155;border-radius:10px;padding:16px}}
  .card h2{{font-size:14px;margin:0 0 12px;color:#cbd5e1;font-weight:600}}
  .kpis{{display:flex;gap:16px;flex-wrap:wrap;margin-bottom:20px}}
  .kpi{{background:#1e293b;border:1px solid #334155;border-radius:10px;
        padding:14px 20px;min-width:140px}}
  .kpi .v{{font-size:20px;font-weight:700;color:#38bdf8}}
  .kpi .l{{font-size:12px;color:#94a3b8;margin-top:2px}}
  svg text.lbl{{fill:#94a3b8;font-size:11px}}
  svg text.val{{fill:#e2e8f0;font-size:11px}}
</style>
</head>
<body>
<h1>Retail Financial DWH — KPI Dashboard</h1>
{banner}
<div class="kpis">{kpi_cards}</div>
<div class="grid">
{_line_chart("Revenue by day (last 30)", day_rows)}
{_bar_chart("Revenue by channel", ch_rows)}
{_bar_chart("Top 10 stores by revenue", store_rows)}
{_bar_chart("Top 10 products by revenue", prod_rows)}
{_line_chart("Refunds by day (last 30)", refund_rows)}
</div>
</body>
</html>
"""

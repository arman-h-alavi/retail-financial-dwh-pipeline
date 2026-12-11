"""Read-only KPI API + dashboard over the mart layer.

Serves exclusively through the read-only role (retail_ro) so the service can
never mutate warehouse state. All monetary values are BIGINT minor units.
"""

from __future__ import annotations

import logging
from contextlib import contextmanager
from typing import Any, Iterator

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse

from retail.common.config import dataset
from retail.common.db import connect

log = logging.getLogger(__name__)

app = FastAPI(
    title="Retail Financial DWH — KPI API",
    version="1.0.0",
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


# --------------------------------------------------------------------------- #
# Health
# --------------------------------------------------------------------------- #
@app.get("/health")
def health() -> dict[str, Any]:
    try:
        rows = _rows(
            "SELECT max(last_success_at) AS last_success_at "
            "FROM ops.v_last_success WHERE stage = 'reconcile'"
        )
        last = rows[0]["last_success_at"] if rows else None
        _rows("SELECT 1 AS ok")
    except Exception as exc:  # pragma: no cover - defensive
        log.exception("health check failed")
        raise HTTPException(status_code=503, detail=f"unhealthy: {exc}") from exc
    return {
        "status": "ok",
        "dataset": dataset(),
        "last_reconcile_success_at": last,
    }


# --------------------------------------------------------------------------- #
# KPI endpoints
# --------------------------------------------------------------------------- #
@app.get("/api/v1/kpi/summary")
def kpi_summary() -> dict[str, Any]:
    return _one(
        """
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
        """
    )


@app.get("/api/v1/kpi/daily")
def kpi_daily(
    limit: int = Query(60, ge=1, le=1000),
    channel: str | None = None,
) -> list[dict[str, Any]]:
    sql = """
        SELECT sale_date, channel, region, category,
               line_count, units, revenue_minor, cost_minor, margin_minor
        FROM mart.mv_daily_sales
        {where}
        ORDER BY sale_date DESC
        LIMIT %s
    """
    if channel:
        return _rows(sql.format(where="WHERE channel = %s"), (channel.upper(), limit))
    return _rows(sql.format(where=""), (limit,))


@app.get("/api/v1/kpi/stores")
def kpi_stores(limit: int = Query(20, ge=1, le=500)) -> list[dict[str, Any]]:
    return _rows(
        """
        SELECT store_id, channel, region, line_count, units,
               revenue_minor, cost_minor, margin_minor, margin_pct
        FROM mart.mv_store_performance
        ORDER BY revenue_minor DESC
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
        ORDER BY revenue_minor DESC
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
        ORDER BY return_date DESC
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
# Dashboard
# --------------------------------------------------------------------------- #
@app.get("/dashboard", response_class=HTMLResponse)
def dashboard() -> str:
    return DASHBOARD_HTML


DASHBOARD_HTML = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Retail DWH — KPI Dashboard</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.1/dist/chart.umd.min.js"></script>
<style>
  body{font-family:system-ui,sans-serif;margin:0;padding:24px;background:#0f172a;color:#e2e8f0}
  h1{font-size:20px;margin:0 0 4px}
  .sub{color:#94a3b8;font-size:13px;margin-bottom:20px}
  .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(320px,1fr));gap:18px}
  .card{background:#1e293b;border:1px solid #334155;border-radius:10px;padding:16px}
  .card h2{font-size:14px;margin:0 0 12px;color:#cbd5e1;font-weight:600}
  canvas{width:100%!important;height:260px!important}
  .kpis{display:flex;gap:24px;flex-wrap:wrap;margin-bottom:20px}
  .kpi{background:#1e293b;border:1px solid #334155;border-radius:10px;padding:14px 20px;min-width:150px}
  .kpi .v{font-size:20px;font-weight:700;color:#38bdf8}
  .kpi .l{font-size:12px;color:#94a3b8;margin-top:2px}
</style>
</head>
<body>
<h1>Retail Financial DWH — KPI Dashboard</h1>
<div class="sub" id="sub">loading…</div>
<div class="kpis" id="kpis"></div>
<div class="grid">
  <div class="card"><h2>Revenue by day (last 30)</h2><canvas id="c1"></canvas></div>
  <div class="card"><h2>Revenue by channel</h2><canvas id="c2"></canvas></div>
  <div class="card"><h2>Top 10 stores by revenue</h2><canvas id="c3"></canvas></div>
  <div class="card"><h2>Top 10 products by revenue</h2><canvas id="c4"></canvas></div>
  <div class="card"><h2>Refunds by day (last 30)</h2><canvas id="c5"></canvas></div>
</div>
<script>
const money = v => (v/100).toLocaleString(undefined,{maximumFractionDigits:0});
const COLORS = ['#38bdf8','#a78bfa','#34d399','#fbbf24','#f87171','#22d3ee','#f472b6','#4ade80'];
async function j(u){const r=await fetch(u);if(!r.ok)throw new Error(u+' '+r.status);return r.json();}

(async () => {
  const [sum, daily, stores, products, returns] = await Promise.all([
    j('/api/v1/kpi/summary'), j('/api/v1/kpi/daily?limit=30'),
    j('/api/v1/kpi/stores?limit=10'), j('/api/v1/kpi/products?limit=10'),
    j('/api/v1/kpi/returns?limit=30')
  ]);
  document.getElementById('sub').textContent =
    'lines ' + sum.line_count.toLocaleString() + ' · units ' + sum.units.toLocaleString() +
    ' · margin ' + sum.margin_pct + '%';
  document.getElementById('kpis').innerHTML = [
    ['Revenue', money(sum.revenue_minor)],
    ['Cost', money(sum.cost_minor)],
    ['Margin', money(sum.margin_minor)],
    ['Margin %', sum.margin_pct + '%'],
    ['Units', sum.units.toLocaleString()]
  ].map(([l,v]) => `<div class="kpi"><div class="v">${v}</div><div class="l">${l}</div></div>`).join('');

  // 1. revenue by day
  const byDay = {};
  daily.forEach(r => { byDay[r.sale_date] = (byDay[r.sale_date]||0) + Number(r.revenue_minor); });
  const days = Object.keys(byDay).sort();
  new Chart(document.getElementById('c1'), {
    type:'line',
    data:{labels:days,datasets:[{label:'Revenue',data:days.map(d=>byDay[d]/100),
      borderColor:'#38bdf8',backgroundColor:'rgba(56,189,248,.15)',fill:true,tension:.3,pointRadius:0}]},
    options:{plugins:{legend:{display:false}},scales:{y:{ticks:{color:'#94a3b8'}},x:{ticks:{color:'#94a3b8',maxTicksLimit:8}}}}
  });

  // 2. revenue by channel
  const byCh = {};
  daily.forEach(r => { byCh[r.channel] = (byCh[r.channel]||0) + Number(r.revenue_minor); });
  new Chart(document.getElementById('c2'), {
    type:'doughnut',
    data:{labels:Object.keys(byCh),datasets:[{data:Object.values(byCh).map(v=>v/100),backgroundColor:COLORS}]},
    options:{plugins:{legend:{labels:{color:'#cbd5e1'}}}}
  });

  // 3. top stores
  new Chart(document.getElementById('c3'), {
    type:'bar',
    data:{labels:stores.map(s=>s.store_id),datasets:[{label:'Revenue',data:stores.map(s=>Number(s.revenue_minor)/100),backgroundColor:'#a78bfa'}]},
    options:{indexAxis:'y',plugins:{legend:{display:false}},scales:{x:{ticks:{color:'#94a3b8'}},y:{ticks:{color:'#94a3b8'}}}}
  });

  // 4. top products
  new Chart(document.getElementById('c4'), {
    type:'bar',
    data:{labels:products.map(p=>p.product_name||p.product_id),datasets:[{label:'Revenue',data:products.map(p=>Number(p.revenue_minor)/100),backgroundColor:'#34d399'}]},
    options:{indexAxis:'y',plugins:{legend:{display:false}},scales:{x:{ticks:{color:'#94a3b8'}},y:{ticks:{color:'#94a3b8'}}}}
  });

  // 5. refunds by day
  const byRd = {};
  returns.forEach(r => { byRd[r.return_date] = (byRd[r.return_date]||0) + Number(r.refund_minor); });
  const rdays = Object.keys(byRd).sort();
  new Chart(document.getElementById('c5'), {
    type:'bar',
    data:{labels:rdays,datasets:[{label:'Refunds',data:rdays.map(d=>byRd[d]/100),backgroundColor:'#f87171'}]},
    options:{plugins:{legend:{display:false}},scales:{y:{ticks:{color:'#94a3b8'}},x:{ticks:{color:'#94a3b8',maxTicksLimit:8}}}}
  });
})().catch(e => { document.getElementById('sub').textContent = 'ERROR: ' + e.message; });
</script>
</body>
</html>
"""

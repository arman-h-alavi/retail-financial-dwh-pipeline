"""Tests for the read-only KPI API (#24).

Skipped automatically when no Postgres is reachable, so `pytest -q` stays green
on machines without a running warehouse.
"""

from __future__ import annotations

import pytest

pytest.importorskip("httpx")

from fastapi.testclient import TestClient  # noqa: E402

from retail.api.main import app  # noqa: E402
from retail.common.config import dataset  # noqa: E402
from retail.common.db import connect  # noqa: E402


def _mart_ready() -> bool:
    """True only when the mart layer exists AND is populated.

    CI runs `docker/initdb/01_init.sh`, which creates the warehouse schemas but
    does not build `mart.*`; the API tests must skip there instead of failing
    with UndefinedTable.
    """
    try:
        with connect(dataset(), readonly=True) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT to_regclass('mart.mv_daily_sales')")
                if cur.fetchone()[0] is None:
                    return False
                cur.execute("SELECT count(*) FROM mart.mv_daily_sales")
                return (cur.fetchone()[0] or 0) > 0
    except Exception:
        return False


pytestmark = pytest.mark.skipif(
    not _mart_ready(), reason="mart layer not built/populated"
)


@pytest.fixture(scope="module")
def client() -> TestClient:
    return TestClient(app)


def test_health_ok(client: TestClient) -> None:
    r = client.get("/health")
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "ok"
    assert body["dataset"] in {"dev", "standard"}
    assert body["db"] == "ok"
    assert "last_reconcile_success_at" in body


def test_summary_shape(client: TestClient) -> None:
    r = client.get("/api/v1/kpi/summary")
    assert r.status_code == 200
    body = r.json()
    for key in (
        "line_count",
        "units",
        "revenue_minor",
        "cost_minor",
        "margin_minor",
        "margin_pct",
    ):
        assert key in body
    assert body["line_count"] >= 0
    # money is BIGINT minor units -> must be integers, never floats
    assert isinstance(body["revenue_minor"], int)
    assert isinstance(body["cost_minor"], int)
    assert body["margin_minor"] == body["revenue_minor"] - body["cost_minor"]


def test_daily_limit_and_channel_filter(client: TestClient) -> None:
    r = client.get("/api/v1/kpi/daily", params={"limit": 5})
    assert r.status_code == 200
    rows = r.json()
    assert len(rows) <= 5
    for row in rows:
        assert {"sale_date", "channel", "revenue_minor"} <= set(row)

    r2 = client.get("/api/v1/kpi/daily", params={"limit": 5, "channel": "pos"})
    assert r2.status_code == 200
    assert all(row["channel"] == "POS" for row in r2.json())


def test_daily_rejects_bad_limit(client: TestClient) -> None:
    assert client.get("/api/v1/kpi/daily", params={"limit": 0}).status_code == 422
    assert client.get("/api/v1/kpi/daily", params={"limit": 5000}).status_code == 422


def test_summary_rejects_inverted_date_range(client: TestClient) -> None:
    r = client.get(
        "/api/v1/kpi/summary",
        params={"date_from": "2024-12-31", "date_to": "2024-01-01"},
    )
    assert r.status_code == 422
    assert "date_from" in r.json()["detail"]


def test_daily_rejects_inverted_date_range(client: TestClient) -> None:
    r = client.get(
        "/api/v1/kpi/daily",
        params={"date_from": "2024-12-31", "date_to": "2024-01-01"},
    )
    assert r.status_code == 422


def test_summary_rejects_unknown_channel(client: TestClient) -> None:
    r = client.get("/api/v1/kpi/summary", params={"channel": "no-such-channel"})
    assert r.status_code == 422
    assert "unknown channel" in r.json()["detail"]


def test_summary_rejects_empty_channel(client: TestClient) -> None:
    r = client.get("/api/v1/kpi/summary", params={"channel": "   "})
    assert r.status_code == 422


def test_summary_date_filter_reduces_totals(client: TestClient) -> None:
    full = client.get("/api/v1/kpi/summary").json()
    rows = client.get("/api/v1/kpi/daily", params={"limit": 1000}).json()
    if not rows:
        pytest.skip("no daily rows")
    day = min(str(r["sale_date"]) for r in rows)
    narrowed = client.get(
        "/api/v1/kpi/summary", params={"date_from": day, "date_to": day}
    )
    assert narrowed.status_code == 200
    assert narrowed.json()["line_count"] <= full["line_count"]


def test_summary_channel_filter_matches_daily(client: TestClient) -> None:
    rows = client.get("/api/v1/kpi/daily", params={"limit": 1000}).json()
    if not rows:
        pytest.skip("no daily rows")
    if len(rows) >= 1000:
        pytest.skip("daily window truncated; cannot compare totals")
    channel = rows[0]["channel"]
    summary = client.get("/api/v1/kpi/summary", params={"channel": channel}).json()
    expected = sum(
        r["revenue_minor"] for r in rows if r["channel"] == channel
    )
    assert summary["revenue_minor"] == expected


def test_stores_sorted_by_revenue(client: TestClient) -> None:
    r = client.get("/api/v1/kpi/stores", params={"limit": 10})
    assert r.status_code == 200
    revenues = [row["revenue_minor"] for row in r.json()]
    assert revenues == sorted(revenues, reverse=True)


def test_products_category_filter(client: TestClient) -> None:
    r = client.get("/api/v1/kpi/products", params={"limit": 5, "category": "SPORT"})
    assert r.status_code == 200
    assert all(row["category"] == "SPORT" for row in r.json())


def test_returns_endpoint(client: TestClient) -> None:
    r = client.get("/api/v1/kpi/returns", params={"limit": 5})
    assert r.status_code == 200
    for row in r.json():
        assert {"return_date", "refund_minor", "return_count"} <= set(row)


def test_recon_endpoint(client: TestClient) -> None:
    r = client.get("/api/v1/kpi/recon", params={"limit": 5})
    assert r.status_code == 200
    assert isinstance(r.json(), list)


def test_dashboard_is_offline_and_has_charts(client: TestClient) -> None:
    r = client.get("/dashboard")
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/html")
    html = r.text
    # offline: no CDN / external script / canvas dependency
    assert "cdn." not in html.lower()
    assert "<script" not in html.lower()
    assert "<canvas" not in html.lower()
    # charts are inline SVG
    assert html.count("<svg") >= 3
    assert "<polyline" in html or "<rect" in html


def test_dashboard_escapes_and_renders_kpis(client: TestClient) -> None:
    html = client.get("/dashboard").text
    assert "KPI Dashboard" in html
    assert "Margin %" in html
    assert "ERROR:" not in html


def test_api_uses_readonly_role() -> None:
    """The API must never connect with the ETL (read-write) role."""
    from retail.common import db

    with db.connect(dataset(), readonly=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT current_user")
            assert cur.fetchone()[0] == "retail_ro"

"""retail.ops.views against a fake connection, and its view columns against sql/00_common.sql."""

import re
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest

from retail.ops import views

ROOT = Path(__file__).resolve().parents[2]
STATUS_COLUMNS = ["batch_id", "stage", "run_id", "status", "started_at", "finished_at", "duration_s",
                  "rows_in", "rows_valid", "rows_rejected", "rows_duplicate", "message", "triggered_by"]


class Database:
    def __init__(self, readable=True):
        self.readable = readable
        self.committed = []  # One list of statements per committed transaction.

    @contextmanager
    def connect(self):
        statements = []

        def execute(query, params=None):
            statements.append(" ".join(query.split()))
            return SimpleNamespace(fetchone=lambda: (self.readable,))

        yield SimpleNamespace(execute=execute)
        self.committed.append(statements)  # Reached only without an exception.


def view(statements, name):
    found = [text for text in statements if text.startswith(f"CREATE OR REPLACE VIEW {name} AS")]
    assert len(found) == 1, f"{name} is created {len(found)} times"
    return found[0]


def columns(statement):
    """Output column names of CREATE VIEW ... AS SELECT [DISTINCT ON (...)] <list> FROM ..."""
    select = re.search(r"\bSELECT\s+(?:DISTINCT ON \([^)]*\)\s+)?(.*?)\s+FROM\b", statement, re.S).group(1)
    return [item.split(" AS ")[-1].strip() for item in select.split(",")]


@pytest.fixture
def database(monkeypatch):
    fake = Database()
    monkeypatch.setattr(views, "connect", fake.connect)
    return fake


def test_both_views_are_created_with_their_contract_columns(database):
    views.install()
    created = database.committed[0]
    assert columns(view(created, "ops.v_last_success")) == ["batch_id", "stage", "last_success_at"]
    status = view(created, "ops.v_pipeline_status")
    assert columns(status) == STATUS_COLUMNS
    # The latest attempt per batch and stage, also when two attempts started at the same moment.
    assert "DISTINCT ON (batch_id, stage)" in status
    assert status.endswith("ORDER BY batch_id, stage, started_at DESC, run_id DESC")
    assert "WHERE status = 'SUCCESS'" in view(created, "ops.v_last_success")


def test_the_api_role_may_read_the_health_view(database):
    views.install()
    assert len(database.committed) == 2
    grants = database.committed[1]
    assert grants[:2] == ["GRANT USAGE ON SCHEMA ops TO retail_ro", "GRANT SELECT ON ops.v_last_success TO retail_ro"]
    # Both grants are checked: GRANT only warns when the current role may not grant.
    assert "has_schema_privilege('retail_ro', 'ops', 'USAGE')" in grants[2]
    assert "has_table_privilege('retail_ro', 'ops.v_last_success', 'SELECT')" in grants[2]


def test_an_unreadable_view_is_an_error_but_the_views_stay(database):
    # GRANT only warns when the role may not grant, so the result is checked.
    database.readable = False
    with pytest.raises(RuntimeError, match="retail_ro cannot read ops.v_last_success"):
        views.install()
    assert len(database.committed) == 1  # The views were committed before the grants.


def test_columns_match_the_placeholder_view_of_00_common(database):
    # CREATE OR REPLACE VIEW cannot rename a column: a database initialised with sql/00_common.sql
    # refuses another column list. Person 5 may also drop the view from that file.
    text = " ".join((ROOT / "sql" / "00_common.sql").read_text(encoding="utf-8").split())
    placeholder = re.search(r"CREATE OR REPLACE VIEW ops\.v_last_success AS .*?;", text)
    views.install()
    if placeholder:
        assert columns(placeholder.group(0)) == columns(view(database.committed[0], "ops.v_last_success"))

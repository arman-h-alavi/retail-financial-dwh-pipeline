from types import SimpleNamespace

import pytest
from psycopg import sql

from retail.ops import pgtools, snapshot


@pytest.fixture
def psql(monkeypatch):
    """Replace psql by a fake that records its command line and returns a prepared result."""
    calls = []
    result = SimpleNamespace(returncode=0, stdout="1|transform|10|10\n", stderr="")

    def run(command, **options):
        calls.append((command, options))
        return result

    monkeypatch.setattr(snapshot.subprocess, "run", run)
    return SimpleNamespace(calls=calls, result=result)


def test_mock_snapshot_is_read_in_one_read_only_transaction(psql):
    assert snapshot.kpis("retail_dev", mock=True) == "1|transform|10|10\n"
    command, options = psql.calls[0]
    assert command[:2] == ["psql", "-X"] and "ON_ERROR_STOP=1" in command
    assert command[command.index("-d") + 1] == "retail_dev"
    start = command.index("--single-transaction")
    assert command[start + 1:] == ["-c", "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
                                   "-c", "SET LOCAL lock_timeout = '60s'",  # A rebuilt table must not hang it.
                                   "-c", snapshot.MOCK_KPIS]
    assert options["env"]["PGTZ"] == "UTC"


def test_exported_snapshot_is_set_before_the_query(psql):
    snapshot.kpis("retail_dev", mock=True, exported_snapshot="00000003-0000001B-1")
    command, _ = psql.calls[0]
    # SET TRANSACTION SNAPSHOT has to come before anything else that follows the isolation level.
    assert command[-6:-2] == ["-c", "SET TRANSACTION SNAPSHOT '00000003-0000001B-1'",
                              "-c", "SET LOCAL lock_timeout = '60s'"]


def test_team_snapshot_runs_the_kpi_file_of_person_4(psql, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with pytest.raises(FileNotFoundError, match="repository root"):
        snapshot.kpis("retail_dev", mock=False)
    (tmp_path / "scripts").mkdir()
    (tmp_path / "scripts" / "snapshot_kpis.sql").write_text("SELECT 1", encoding="utf-8")
    snapshot.kpis("retail_dev", mock=False)
    command, _ = psql.calls[0]
    assert command[-2:] == ["-f", str(snapshot.KPI_FILE)]


def test_snapshot_failures_are_not_mistaken_for_data(psql):
    psql.result.stdout = "\n"
    with pytest.raises(ValueError, match="no data"):
        snapshot.kpis("retail_dev", mock=True)
    psql.result.stdout = "1\n"
    psql.result.stderr = "WARNING:  there is no transaction in progress\n"
    with pytest.raises(ValueError, match="BEGIN, COMMIT or ROLLBACK"):
        snapshot.kpis("retail_dev", mock=True)
    psql.result.returncode = 3
    psql.result.stderr = "ERROR:  relation \"mart.kpi\" does not exist\n"
    with pytest.raises(RuntimeError, match="psql exit code 3.*mart.kpi"):
        snapshot.kpis("retail_dev", mock=True)


def test_identical_snapshots_leave_an_empty_diff_and_a_verdict(tmp_path):
    before, after, result = tmp_path / "before.txt", tmp_path / "after.txt", tmp_path / "result.diff"
    before.write_text("a|1\nb|2\n", encoding="utf-8")
    after.write_bytes(b"a|1\r\nb|2\r\n")  # Line endings of the capturing platform do not matter.
    result.write_text("left by an earlier run", encoding="utf-8")
    verdict = snapshot.compare(before, after, result)
    assert verdict.startswith("IDENTICAL: before.txt and after.txt (2 lines, sha256 ")
    assert result.read_bytes() == b""


def test_different_snapshots_fail_with_a_diff(tmp_path):
    before, after, result = tmp_path / "before.txt", tmp_path / "after.txt", tmp_path / "result.diff"
    before.write_text("a|1\nb|2\n", encoding="utf-8")
    after.write_text("a|1\nb|3\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Snapshots diverged"):
        snapshot.compare(before, after, result)
    assert "-b|2\n+b|3\n" in result.read_text(encoding="utf-8")


def test_changed_row_order_is_reported_as_such(tmp_path):
    before, after, result = tmp_path / "before.txt", tmp_path / "after.txt", tmp_path / "result.diff"
    before.write_text("a|1\nb|2\n", encoding="utf-8")
    after.write_text("b|2\na|1\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Only the row order differs"):
        snapshot.compare(before, after, result)
    assert result.read_text(encoding="utf-8")


class Catalog:
    """Fake connection: a table list for the catalog query, one prepared row per table query."""

    def __init__(self, tables, rows):
        self.tables, self.rows, self.queries = tables, list(rows), []

    def execute(self, query, params=None):
        self.queries.append((query, params))
        result = self.tables if params is not None else [self.rows.pop(0)]
        return SimpleNamespace(fetchall=lambda: result, fetchone=lambda: result[0])


def test_table_counts_and_fingerprints_list_every_table():
    tables = [("dwh", "dim_customer"), ("dwh", "fact_sales")]
    conn = Catalog(tables, [(500,), (10000,)])
    assert snapshot.table_counts(conn, ("dwh", "mart")) == "dwh.dim_customer|500\ndwh.fact_sales|10000\n"
    assert conn.queries[0][1] == (["dwh", "mart"],)
    # Compared as objects: psycopg 3.1 cannot render an identifier without a connection.
    assert conn.queries[1][0] == sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier("dwh", "dim_customer"))

    conn = Catalog(tables, [(500, 12345), (10000, -99)])
    assert snapshot.table_fingerprints(conn, ("dwh",)) == "dwh.dim_customer|500|12345\ndwh.fact_sales|10000|-99\n"
    assert "hashtextextended(t::text, 0)" in repr(conn.queries[1][0])
    assert sql.Identifier("dwh", "dim_customer") in list(conn.queries[1][0])
    assert snapshot.table_fingerprints(Catalog([], []), ("dwh",)) == ""


def test_evidence_files_use_lf_on_every_platform(tmp_path):
    snapshot.save(tmp_path / "evidence.txt", "first\nsecond\n")
    assert (tmp_path / "evidence.txt").read_bytes() == b"first\nsecond\n"


class Server:
    def __init__(self, version_num):
        self.version_num = version_num

    def execute(self, query):
        assert query == "SHOW server_version_num"
        return SimpleNamespace(fetchone=lambda: (self.version_num,))


def fake_tools(monkeypatch, versions):
    def run(command, **options):
        if command[0] not in versions:
            raise FileNotFoundError(command[0])
        return SimpleNamespace(stdout=versions[command[0]] + "\n")

    monkeypatch.setattr(pgtools.subprocess, "run", run)


def test_matching_client_tools_are_accepted(monkeypatch):
    fake_tools(monkeypatch, {"pg_dump": "pg_dump (PostgreSQL) 16.11", "pg_restore": "pg_restore (PostgreSQL) 16.4"})
    assert pgtools.require_matching_clients(Server("160011"), ("pg_dump", "pg_restore")) == {
        "pg_dump": "pg_dump (PostgreSQL) 16.11", "pg_restore": "pg_restore (PostgreSQL) 16.4"}


@pytest.mark.parametrize("version", ["pg_restore (PostgreSQL) 17.2", "pg_restore (PostgreSQL) 15.10 (Debian 15.10-0+deb12u1)",
                                     "something else"])
def test_client_tools_of_another_major_version_are_refused(monkeypatch, version):
    fake_tools(monkeypatch, {"pg_restore": version})
    with pytest.raises(RuntimeError, match="postgresql-client-16"):
        pgtools.require_matching_clients(Server("160004"), ("pg_restore",))


def test_missing_client_tool_is_named(monkeypatch):
    fake_tools(monkeypatch, {})
    with pytest.raises(RuntimeError, match="pg_dump is not on PATH"):
        pgtools.require_matching_clients(Server("160004"), ("pg_dump",))

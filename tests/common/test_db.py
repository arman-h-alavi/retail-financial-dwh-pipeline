"""Integration: needs a running Postgres initialised by docker/initdb/01_init.sh."""
import psycopg
import pytest

from retail.common import connect


@pytest.fixture()
def conn():
    try:
        c = connect("dev")
    except psycopg.OperationalError as e:
        pytest.skip(f"Postgres not reachable: {e}")
    yield c
    c.close()


def test_batches_and_utc(conn):
    assert conn.execute("SELECT count(*) FROM ops.batch").fetchone()[0] == 3
    assert conn.execute("SELECT current_setting('timezone')").fetchone()[0] == "UTC"


def test_readonly_role_cannot_write():
    try:
        c = connect("dev", readonly=True)
    except psycopg.OperationalError as e:
        pytest.skip(f"Postgres not reachable: {e}")
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        c.execute("INSERT INTO ops.batch VALUES (9, now(), now())")
    c.close()


def test_etl_role_attrs(conn):
    r = conn.execute(
        "SELECT rolcreatedb, rolreplication FROM pg_roles WHERE rolname='retail_etl'"
    ).fetchone()
    assert r == (True, True)

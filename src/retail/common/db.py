import os

import psycopg

from .config import db_name


def connect(ds: str | None = None, *, readonly: bool = False) -> psycopg.Connection:
    """autocommit=False, session TZ = UTC. readonly=True uses role retail_ro (API_PG*)."""
    if readonly:
        user = os.getenv("API_PGUSER", "retail_ro")
        password = os.getenv("API_PGPASSWORD", "")
    else:
        user = os.getenv("PGUSER", "retail_etl")
        password = os.getenv("PGPASSWORD", "")
    conn = psycopg.connect(
        host=os.getenv("PGHOST", "localhost"),
        port=int(os.getenv("PGPORT", "5432")),
        dbname=db_name(ds),
        user=user,
        password=password,
        autocommit=False,
    )
    conn.execute("SET TIME ZONE 'UTC'")
    return conn

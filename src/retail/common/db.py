import os

import psycopg

from .config import dbname


def connect(readonly: bool = False, autocommit: bool = False) -> psycopg.Connection:
    """Connection to the current DATASET db. Session timezone is always UTC."""
    user = "retail_ro" if readonly else "retail_etl"
    pw_var = "RETAIL_RO_PASSWORD" if readonly else "RETAIL_ETL_PASSWORD"
    conn = psycopg.connect(
        host=os.getenv("PGHOST", "postgres"),
        port=int(os.getenv("PGPORT", "5432")),
        dbname=dbname(),
        user=user,
        password=os.getenv(pw_var, ""),
        autocommit=autocommit,
        options="-c timezone=UTC",
    )
    if readonly:
        conn.read_only = True
    return conn

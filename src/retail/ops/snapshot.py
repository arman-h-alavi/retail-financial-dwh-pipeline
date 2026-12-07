"""Snapshots that show whether the content of a database changed."""

import difflib
import hashlib
import os
import subprocess
import sys
from pathlib import Path

from psycopg import sql

KPI_FILE = Path("scripts/snapshot_kpis.sql")  # Person 4's deterministic KPI query, from the repository root.
PROJECT_SCHEMAS = ("raw", "stg", "oltp", "dwh", "mart", "ops")
LOCK_TIMEOUT = "60s"  # How long the KPI snapshot waits for a lock that a concurrent rebuild holds.
MOCK_KPIS = """
SELECT batch_id, stage, rows_in, synthetic_kpi
FROM ops.mock_stage_state
WHERE stage IN ('transform', 'mart', 'reconcile')
ORDER BY batch_id, stage
"""
# PostgreSQL only warns about these, but they mean that the KPI file ended the transaction
# psql opened for it, so the snapshot was not read in one consistent transaction.
TRANSACTION_WARNINGS = ("there is already a transaction in progress", "there is no transaction in progress")


def save(path: Path, text: str) -> None:
    """Write an evidence file with LF line endings on every platform."""
    path.write_text(text, encoding="utf-8", newline="\n")


def kpis(database: str, mock: bool, exported_snapshot: str | None = None) -> str:
    """Read the KPI snapshot of one database inside a single read-only transaction.

    psql wraps the commands itself, so the KPI file is executed exactly as ``psql -f`` would
    execute it: a missing final semicolon or a UTF-8 BOM in that file does not matter.
    """
    command = ["psql", "-X", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-P", "pager=off", "-d", database,
               "--single-transaction", "-c", "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"]
    if exported_snapshot:
        # The context argument of as_string() is required by psycopg 3.1 and optional from 3.2.
        literal = sql.Literal(exported_snapshot).as_string(None)
        command += ["-c", f"SET TRANSACTION SNAPSHOT {literal}"]
    # A table that is being rebuilt (TRUNCATE, DROP, REFRESH) ends the snapshot with an error
    # instead of a wait that nothing would ever end.
    command += ["-c", f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT}'"]
    if mock:
        command += ["-c", MOCK_KPIS]
    else:
        if not KPI_FILE.is_file():
            raise FileNotFoundError(f"{KPI_FILE} (owned by Person 4) was not found; run from the repository root")
        command += ["-f", str(KPI_FILE)]
    result = subprocess.run(command, env=dict(os.environ, PGTZ="UTC", PGCLIENTENCODING="UTF8"),
                            encoding="utf-8", errors="replace", stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    sys.stderr.write(result.stderr)
    if result.returncode:
        raise RuntimeError(f"The KPI snapshot of {database} failed (psql exit code {result.returncode}): "
                           + " ".join(result.stderr.split())[:500])
    if any(warning in result.stderr for warning in TRANSACTION_WARNINGS):
        raise ValueError(f"{KPI_FILE} must not contain BEGIN, COMMIT or ROLLBACK: "
                         "the snapshot has to be read in one read-only transaction")
    if not result.stdout.strip():
        raise ValueError("KPI snapshot returned no data")
    return result.stdout


def _tables(conn, schemas) -> list:
    return conn.execute("""
        SELECT n.nspname, c.relname
        FROM pg_class AS c JOIN pg_namespace AS n ON n.oid = c.relnamespace
        WHERE c.relkind IN ('r', 'p', 'm') AND NOT c.relispartition AND n.nspname = ANY(%s)
        ORDER BY n.nspname, c.relname
    """, (list(schemas),)).fetchall()


def table_counts(conn, schemas=PROJECT_SCHEMAS) -> str:
    """One ``schema.table|rows`` line per table of the given schemas."""
    lines = []
    for schema, table in _tables(conn, schemas):
        query = sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(schema, table))
        lines.append(f"{schema}.{table}|{conn.execute(query).fetchone()[0]}\n")
    return "".join(lines)


def table_fingerprints(conn, schemas) -> str:
    """One ``schema.table|rows|checksum`` line per table of the given schemas.

    The checksum is the sum of a hash of every row, so it does not depend on the row order
    and changes when any value changes, also when the number of rows stays the same.
    """
    lines = []
    for schema, table in _tables(conn, schemas):
        query = sql.SQL(
            "SELECT count(*), coalesce(sum(hashtextextended(t::text, 0)), 0) FROM {} AS t"
        ).format(sql.Identifier(schema, table))
        rows, checksum = conn.execute(query).fetchone()
        lines.append(f"{schema}.{table}|{rows}|{checksum}\n")
    return "".join(lines)


def compare(before: Path, after: Path, destination: Path) -> str:
    """Write the difference of two snapshots and fail when there is one.

    Identical snapshots leave an empty file, which is what the acceptance tests ask for. An
    empty file alone does not show that anything was compared, so the returned line names both
    files, their size and their SHA-256; the callers keep it in their result file.
    """
    old = before.read_text(encoding="utf-8")
    new = after.read_text(encoding="utf-8")
    if old == new:
        save(destination, "")
        digest = hashlib.sha256(old.encode("utf-8")).hexdigest()
        return f"IDENTICAL: {before.name} and {after.name} ({len(old.splitlines())} lines, sha256 {digest})"
    diff = "".join(difflib.unified_diff(old.splitlines(keepends=True), new.splitlines(keepends=True),
                                        fromfile=before.name, tofile=after.name))
    save(destination, diff)
    if sorted(old.splitlines()) == sorted(new.splitlines()):
        raise ValueError(f"Only the row order differs between {before.name} and {after.name}: every query "
                         f"of the snapshot needs a total ORDER BY. See {destination}")
    raise ValueError(f"Snapshots diverged. See {destination}")

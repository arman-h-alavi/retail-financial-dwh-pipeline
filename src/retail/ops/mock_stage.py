"""Contract-compatible stage double for developing the DAG before the team commands exist.

The ingest double compares the SHA-256 of the three batch files with the Manifest. Row
counts are copied from the Manifest without reading the files and the KPI is synthetic, so
equal numbers say nothing about real data. One row per batch and stage is kept in
ops.mock_stage_state. The double refuses to run on a database that holds loaded batches.

Commands besides the stage names:

    init            create the two tables of the double
    reset --yes     empty the run history and the state of the double (disposable databases only)
    drop            remove the two tables of the double

Controlled failures:

    FAIL_AT=<stage> FAIL_BATCH=<n>      fail inside the stage transaction on every attempt
    RETAIL_OPS_FAIL_ONCE=1              fail only on the first attempt for RETAIL_OPS_FAULT_ID
    RETAIL_OPS_MOCK_DELAY=<seconds>     simulated work time (default 0.2)
    RETAIL_OPS_MOCK_TX_DELAY=<seconds>  keep the stage transaction open after its write (default 0),
                                        so that a stop sent meanwhile has a write to roll back
"""

import argparse
import hashlib
import json
import os
import sys
import time

from psycopg import sql

from retail.ops.common_api import connect, data_dir, emit_summary

MARKER = "Controlled failure inside the transform transaction"
MOCK_PREFIX = "MOCK stage double"
MOCK_NOTE = f"{MOCK_PREFIX}: no team code ran"
REAL_TABLES = (("raw", "pos_sales"), ("raw", "online_sales"), ("raw", "returns"), ("dwh", "fact_sales"))


def install() -> None:
    with connect() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS ops.mock_stage_state (
                batch_id smallint NOT NULL REFERENCES ops.batch,
                stage text NOT NULL,
                rows_in bigint NOT NULL,
                synthetic_kpi bigint NOT NULL,
                PRIMARY KEY (batch_id, stage)
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS ops.mock_stage_fault (
                fault_id text NOT NULL,
                batch_id smallint NOT NULL,
                stage text NOT NULL,
                PRIMARY KEY (fault_id, batch_id, stage)
            )
        """)


def loaded_table(conn) -> str | None:
    """Name a table that holds rows loaded by the team commands, if there is one."""
    for schema, table in REAL_TABLES:
        name = f"{schema}.{table}"
        if conn.execute("SELECT to_regclass(%s) IS NOT NULL", (name,)).fetchone()[0]:
            query = sql.SQL("SELECT EXISTS (SELECT 1 FROM {})").format(sql.Identifier(schema, table))
            if conn.execute(query).fetchone()[0]:
                return name
    return None


def reset() -> None:
    with connect() as conn:
        loaded = loaded_table(conn)
        if loaded:
            raise RuntimeError(f"{loaded} holds loaded rows: this is not a database of the stage double; "
                               "nothing was deleted")
        conn.execute("TRUNCATE ops.pipeline_run, ops.mock_stage_state, ops.mock_stage_fault RESTART IDENTITY")


def drop() -> None:
    with connect() as conn:
        conn.execute("DROP TABLE IF EXISTS ops.mock_stage_state, ops.mock_stage_fault")


def _input_count(batch: int, verify: bool) -> int:
    root = data_dir()
    manifest = json.loads((root / "MANIFEST.json").read_text(encoding="utf-8"))
    if verify:
        names = (f"pos_batch_{batch:02}.csv.gz", f"online_batch_{batch:02}.jsonl.gz",
                 f"returns_batch_{batch:02}.csv.gz")
        for name in names:
            expected = manifest["sha256"][name]
            with (root / name).open("rb") as stream:
                actual = hashlib.file_digest(stream, "sha256").hexdigest()
            if actual != expected:
                raise ValueError(f"SHA-256 mismatch for {name}: expected {expected}, got {actual}")
    return sum(manifest["stats"]["batches"][str(batch)].values())


def _fault_id() -> str:
    return os.getenv("RETAIL_OPS_FAULT_ID") or "manual"


def _fails(stage: str, batch: int) -> bool:
    if os.getenv("FAIL_AT") != stage or os.getenv("FAIL_BATCH", "2") != str(batch):
        return False
    if os.getenv("RETAIL_OPS_FAIL_ONCE") != "1":
        return True
    # The marker is committed on its own connection: it has to survive the rollback of the
    # failing stage transaction, otherwise the retry would fail again.
    with connect() as conn:
        return conn.execute("""
            INSERT INTO ops.mock_stage_fault (fault_id, batch_id, stage) VALUES (%s, %s, %s)
            ON CONFLICT DO NOTHING RETURNING 1
        """, (_fault_id(), batch, stage)).fetchone() is not None


def _failure_message(stage: str, batch: int) -> str:
    return f"{MARKER} (stage={stage}, batch={batch}, fault={_fault_id()})"


def _apply(stage: str, batch: int, rows: int) -> None:
    prior = {"validate": "ingest", "transform": "validate", "mart": "transform", "reconcile": "mart"}
    with connect() as conn:
        loaded = loaded_table(conn)
        if loaded:
            raise ValueError(f"{loaded} holds loaded rows: the stage double does not run next to real data "
                             "(is RETAIL_OPS_MOCK set by mistake?)")
        if stage in prior and not conn.execute("""
            SELECT 1 FROM ops.mock_stage_state WHERE batch_id = %s AND stage = %s
        """, (batch, prior[stage])).fetchone():
            raise ValueError(f"Batch {batch} has no committed {prior[stage]} result")

        conn.execute("""
            INSERT INTO ops.mock_stage_state (batch_id, stage, rows_in, synthetic_kpi)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (batch_id, stage) DO UPDATE
            SET rows_in = EXCLUDED.rows_in, synthetic_kpi = EXCLUDED.synthetic_kpi
        """, (batch, stage, rows, batch * rows))
        hold = float(os.getenv("RETAIL_OPS_MOCK_TX_DELAY") or 0)
        if hold > 0:
            # The write is still uncommitted: a stop that arrives now must leave nothing behind.
            time.sleep(hold)
        if _fails(stage, batch):
            # Raised after the write and before the commit: the write above is rolled back.
            raise ValueError(_failure_message(stage, batch))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("stage", choices=("init", "reset", "drop", "ingest", "validate", "transform", "mart",
                                          "reconcile"))
    parser.add_argument("--batch", type=int, choices=(1, 2, 3))
    parser.add_argument("--yes", action="store_true", help="Confirm reset")
    args = parser.parse_args(argv)
    if args.stage == "init":
        install()
        return 0
    if args.stage == "drop":
        drop()
        return 0
    if args.stage == "reset":
        if not args.yes:
            parser.error("reset deletes every row of ops.pipeline_run and the state of the double; add --yes")
        try:
            reset()
        except RuntimeError as exc:
            parser.exit(1, f"{exc}\n")
        return 0
    batch = args.batch or int(os.getenv("BATCH_ID") or 0)
    if batch not in (1, 2, 3):
        parser.error("provide --batch or set BATCH_ID to 1, 2 or 3")

    started = time.monotonic()
    rows = None
    try:
        time.sleep(float(os.getenv("RETAIL_OPS_MOCK_DELAY") or 0.2))
        rows = _input_count(batch, verify=args.stage == "ingest")
        _apply(args.stage, batch, rows)
    except Exception as exc:
        print(exc, file=sys.stderr)
        # The prefix marks a failed attempt of the double in ops.pipeline_run, like a successful one.
        emit_summary(args.stage, batch, status="FAILED", rows_in=rows, rows_valid=None,
                     rows_rejected=None, rows_duplicate=None, duration_s=round(time.monotonic() - started, 3),
                     message=f"{MOCK_PREFIX}: {exc}")
        return 1
    emit_summary(args.stage, batch, status="SUCCESS", rows_in=rows, rows_valid=rows, rows_rejected=0,
                 rows_duplicate=0, duration_s=round(time.monotonic() - started, 3), message=MOCK_NOTE)
    return 0


if __name__ == "__main__":
    sys.exit(main())

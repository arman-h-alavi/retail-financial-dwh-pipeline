"""Print the latest status of each batch and stage.

    python -m retail.ops.report                                   the Batch x stage table
    python -m retail.ops.report --require-complete                exit 1 unless every stage of every
                                                                  batch last ended in SUCCESS
    python -m retail.ops.report --require-complete --since ID     ... with an attempt after run_id ID
    python -m retail.ops.report --last-run-id                     the highest run_id so far (0 if none)

Exit codes: 0 done (with --require-complete: complete), 1 incomplete, 2 the status cannot be read
(no connection, or a table or view of schema ops is missing). A script that runs all three batches
saves --last-run-id before it starts and checks --require-complete --since with that value
afterwards: an `airflow dags backfill` that ran nothing (runs that had already succeeded, or exit
code 0 with "Backfill cannot be created") then fails the check instead of passing on old rows.
"""

import argparse
import sys
from datetime import timezone

import psycopg

from retail.ops.common_api import connect, dataset, db_name

MOCK_PREFIX = "MOCK stage double"  # Starts every message of retail.ops.mock_stage, successful or failed.
MESSAGE_WIDTH = 70
HEADER = ("Batch", "Stage", "Status", "Seconds", "In", "Valid", "Rejected", "Duplicate",
          "Started (UTC)", "Last success (UTC)", "Triggered by", "Message")
TABLES = ("ops.batch", "ops.pipeline_run")  # From sql/00_common.sql.
VIEWS = ("ops.v_pipeline_status", "ops.v_last_success")  # From python -m retail.ops.views.
# The latest attempt of every batch and stage; the last column, run_id, is not displayed.
QUERY = """
    SELECT b.batch_id, s.stage, coalesce(p.status, 'PENDING'), p.duration_s,
           extract(epoch FROM clock_timestamp() - p.started_at),
           p.rows_in, p.rows_valid, p.rows_rejected, p.rows_duplicate,
           p.started_at, t.last_success_at, p.triggered_by, p.message, p.run_id
    FROM ops.batch AS b
    CROSS JOIN (VALUES (1, 'ingest'), (2, 'validate'), (3, 'transform'),
                       (4, 'reconcile')) AS s(position, stage)
    LEFT JOIN ops.v_pipeline_status AS p USING (batch_id, stage)
    LEFT JOIN ops.v_last_success AS t USING (batch_id, stage)
    ORDER BY b.batch_id, s.position
"""


class Unreadable(Exception):
    """The status cannot be read; the message says what to do."""


def _time(value) -> str:
    return "-" if value is None else value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _text(value) -> str:
    return "-" if value is None else str(value)


def _message(value) -> str:
    text = " ".join((value or "").split())
    if len(text) > MESSAGE_WIDTH:
        text = text[:MESSAGE_WIDTH - 3] + "..."
    return text or "-"


def _row(batch, stage, status, duration, elapsed, rows_in, valid, rejected, duplicate,
         started, last_success, triggered_by, message) -> tuple:
    if duration is None and status == "RUNNING":
        seconds = f">{elapsed:.0f}"  # Still running, or left behind by a killed worker.
    else:
        seconds = _text(duration)
    return (str(batch), stage, status, seconds, _text(rows_in), _text(valid), _text(rejected),
            _text(duplicate), _time(started), _time(last_success), _text(triggered_by), _message(message))


def render(database: str, generated_at, rows: list) -> str:
    display = [HEADER, *(_row(*row) for row in rows)]
    widths = [max(map(len, column)) for column in zip(*display)]
    lines = [f"database={database}  generated_at_utc={_time(generated_at)}"]
    lines += ["  ".join(value.ljust(width) for value, width in zip(row, widths)).rstrip() for row in display]
    if any(row[2] == "RUNNING" for row in rows):
        lines.append("RUNNING shows the seconds since the attempt started. A row left behind by a killed worker "
                     "is closed as FAILED by the next attempt of the same batch and stage.")
    doubles = sum(1 for row in rows if (row[12] or "").startswith(MOCK_PREFIX))
    if doubles:
        lines.append(f"WARNING: {doubles} of these attempts ran the stage double (RETAIL_OPS_MOCK=1). "
                     "No team code ran and no data was loaded.")
    return "\n".join(lines) + "\n"


def gaps(latest: list, since: int | None = None) -> list[str]:
    """What keeps a run from being complete, from (batch, stage, status, run_id) of the latest attempts."""
    if not latest:
        return ["ops.batch holds no batch"]
    found = []
    for batch, stage, status, run_id in latest:
        if status != "SUCCESS":
            found.append(f"batch {batch} {stage}={status}")
        elif since is not None and run_id <= since:
            found.append(f"batch {batch} {stage} has no attempt after run_id {since}")
    return found


def _absent(conn, names) -> list[str]:
    return [name for name in names if conn.execute("SELECT to_regclass(%s)", (name,)).fetchone()[0] is None]


def _require(conn, names) -> None:
    absent = _absent(conn, TABLES)
    if absent:
        raise Unreadable(f"{', '.join(absent)} missing in {db_name()}: apply sql/00_common.sql first "
                         "(the database init of Person 5)")
    absent = _absent(conn, names)
    if absent:
        raise Unreadable(f"{', '.join(absent)} missing in {db_name()}: "
                         f"run DATASET={dataset()} python -m retail.ops.views first")


def _read(last_run_id: bool):
    try:
        with connect() as conn:
            if last_run_id:
                _require(conn, ())
                return conn.execute("SELECT coalesce(max(run_id), 0) FROM ops.pipeline_run").fetchone()[0]
            _require(conn, VIEWS)
            database, generated_at = conn.execute("SELECT current_database(), clock_timestamp()").fetchone()
            return database, generated_at, conn.execute(QUERY).fetchall()
    except (psycopg.Error, ValueError) as exc:  # ValueError: a DATASET that retail.common refuses.
        raise Unreadable(f"cannot read the run status: {' '.join(str(exc).split())}") from exc


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m retail.ops.report", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--require-complete", action="store_true",
                      help="after the table, exit with code 1 unless the latest attempt of every batch "
                           "and stage is SUCCESS")
    mode.add_argument("--last-run-id", action="store_true",
                      help="print only the highest run_id of ops.pipeline_run (0 when it is empty)")
    parser.add_argument("--since", type=int, metavar="RUN_ID",
                        help="with --require-complete: every latest attempt must also have a run_id above "
                             "RUN_ID, the value of --last-run-id before the run")
    args = parser.parse_args(argv)
    if args.since is not None and not args.require_complete:
        parser.error("--since works only with --require-complete")
    if args.since is not None and args.since < 0:
        parser.error("--since must not be negative")

    try:
        result = _read(args.last_run_id)
    except Unreadable as exc:
        print(f"report: {exc}", file=sys.stderr)
        return 2
    if args.last_run_id:
        print(result)
        return 0

    database, generated_at, rows = result
    if hasattr(sys.stdout, "reconfigure"):
        # A message may hold characters the console encoding lacks; never fail on printing them.
        sys.stdout.reconfigure(errors="backslashreplace")
    sys.stdout.write(render(database, generated_at, [row[:-1] for row in rows]))
    if not args.require_complete:
        return 0
    found = gaps([(row[0], row[1], row[2], row[-1]) for row in rows], args.since)
    if found:
        print("INCOMPLETE: " + "; ".join(found))
        return 1
    batches = sorted({row[0] for row in rows})
    after = f", each with an attempt after run_id {args.since}" if args.since is not None else ""
    print(f"COMPLETE: the latest attempt of all {len(rows)} stage runs of batches "
          f"{', '.join(map(str, batches))} is SUCCESS{after}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

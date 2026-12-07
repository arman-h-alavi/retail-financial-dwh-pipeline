"""Print the latest status of each batch and stage."""

import sys
from datetime import timezone

from retail.ops.common_api import connect

MOCK_PREFIX = "MOCK stage double"  # Starts every message of retail.ops.mock_stage, successful or failed.
MESSAGE_WIDTH = 70
HEADER = ("Batch", "Stage", "Status", "Seconds", "In", "Valid", "Rejected", "Duplicate",
          "Started (UTC)", "Last success (UTC)", "Triggered by", "Message")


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


def main() -> None:
    with connect() as conn:
        database, generated_at = conn.execute("SELECT current_database(), clock_timestamp()").fetchone()
        rows = conn.execute("""
            SELECT b.batch_id, s.stage, coalesce(p.status, 'PENDING'), p.duration_s,
                   extract(epoch FROM clock_timestamp() - p.started_at),
                   p.rows_in, p.rows_valid, p.rows_rejected, p.rows_duplicate,
                   p.started_at, t.last_success_at, p.triggered_by, p.message
            FROM ops.batch AS b
            CROSS JOIN (VALUES (1, 'ingest'), (2, 'validate'), (3, 'transform'),
                               (4, 'reconcile')) AS s(position, stage)
            LEFT JOIN ops.v_pipeline_status AS p USING (batch_id, stage)
            LEFT JOIN ops.v_last_success AS t USING (batch_id, stage)
            ORDER BY b.batch_id, s.position
        """).fetchall()
    if hasattr(sys.stdout, "reconfigure"):
        # A message may hold characters the console encoding lacks; never fail on printing them.
        sys.stdout.reconfigure(errors="backslashreplace")
    sys.stdout.write(render(database, generated_at, rows))


if __name__ == "__main__":
    main()

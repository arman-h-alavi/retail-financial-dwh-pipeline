from datetime import datetime, timedelta, timezone
from decimal import Decimal

from retail.ops import report

NOW = datetime(2025, 3, 1, 12, 0, 0, tzinfo=timezone.utc)
TEHRAN = timezone(timedelta(hours=3, minutes=30))


def row(batch, stage, status, *, duration=None, elapsed=None, counts=(None,) * 4, started=None, last_success=None,
        triggered_by=None, message=None):
    return (batch, stage, status, duration, elapsed, *counts, started, last_success, triggered_by, message)


def test_report_lists_every_stage_with_its_latest_attempt():
    rows = [
        row(1, "ingest", "SUCCESS", duration=Decimal("1.250000"), elapsed=Decimal("90"), counts=(3505, 3500, 3, 2),
            started=NOW.astimezone(TEHRAN), last_success=NOW + timedelta(seconds=2),
            triggered_by="backfill__2025-01-01T00:00:00+00:00"),
        row(1, "validate", "FAILED", duration=Decimal("0.5"), started=NOW,
            message="line one\nline two " + "x" * 100),
        row(1, "transform", "PENDING"),
    ]
    lines = report.render("retail_dev", NOW, rows).splitlines()
    assert lines[0] == "database=retail_dev  generated_at_utc=2025-03-01 12:00:00"
    assert lines[1].split() == ["Batch", "Stage", "Status", "Seconds", "In", "Valid", "Rejected", "Duplicate",
                                "Started", "(UTC)", "Last", "success", "(UTC)", "Triggered", "by", "Message"]
    assert lines[2].split()[:8] == ["1", "ingest", "SUCCESS", "1.250000", "3505", "3500", "3", "2"]
    assert "2025-03-01 12:00:00  2025-03-01 12:00:02  backfill__2025-01-01T00:00:00+00:00" in lines[2]  # Always UTC.
    message = lines[3].split("  ")[-1]
    assert message.startswith("line one line two xxx") and message.endswith("...") and len(message) == 70
    assert lines[4].split() == ["1", "transform", "PENDING", "-", "-", "-", "-", "-", "-", "-", "-", "-"]
    assert len(lines) == 5 and all(line == line.rstrip() for line in lines)


def test_running_attempt_shows_the_time_since_it_started():
    rows = [row(2, "transform", "RUNNING", elapsed=Decimal("4000.7"), started=NOW)]
    lines = report.render("retail_dev", NOW, rows).splitlines()
    assert lines[2].split()[:4] == ["2", "transform", "RUNNING", ">4001"]
    assert lines[3].startswith("RUNNING shows the seconds since the attempt started")


def test_stage_double_runs_are_flagged():
    rows = [row(1, "ingest", "SUCCESS", message="MOCK stage double: no team code ran"),
            row(1, "transform", "SUCCESS", message="MOCK stage double: no team code ran | Follow-up: MOCK stage"),
            row(1, "reconcile", "SUCCESS", message="reconciled")]
    lines = report.render("retail_dev", NOW, rows).splitlines()
    assert lines[-1].startswith("WARNING: 2 of these attempts ran the stage double")
    assert "WARNING" not in report.render("retail_dev", NOW, rows[2:])


def test_the_report_knows_the_prefix_of_the_stage_double():
    from retail.ops import mock_stage

    # Every message of the double starts with it; the report counts those attempts by it.
    assert report.MOCK_PREFIX == mock_stage.MOCK_PREFIX and mock_stage.MOCK_NOTE.startswith(report.MOCK_PREFIX)

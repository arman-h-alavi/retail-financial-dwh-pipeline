from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import psycopg
import pytest

from retail.ops import report

NOW = datetime(2025, 3, 1, 12, 0, 0, tzinfo=timezone.utc)
TEHRAN = timezone(timedelta(hours=3, minutes=30))
STAGES = ("ingest", "validate", "transform", "reconcile")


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


class Database:
    """The dataset database as report.main reads it: relations, latest attempts, highest run_id."""

    def __init__(self, rows=(), present=report.TABLES + report.VIEWS, last=0, error=None):
        self.rows, self.present, self.last, self.error = list(rows), set(present), last, error

    @contextmanager
    def connect(self):
        if self.error:
            raise self.error

        def execute(query, params=None):
            if "to_regclass" in query:
                found = (params[0] if params[0] in self.present else None,)
                return SimpleNamespace(fetchone=lambda: found)
            if "max(run_id)" in query:
                return SimpleNamespace(fetchone=lambda: (self.last,))
            if "current_database()" in query:
                return SimpleNamespace(fetchone=lambda: ("retail_dev", NOW))
            if query == report.QUERY:
                return SimpleNamespace(fetchall=lambda: list(self.rows))
            raise AssertionError(f"unexpected query: {query}")

        yield SimpleNamespace(execute=execute)


def latest(statuses=None, run_ids=None):
    """Rows of report.QUERY for batches 1-3: SUCCESS unless ``statuses`` says otherwise; run_id 101..112."""
    statuses, run_ids = statuses or {}, run_ids or {}
    rows = []
    for number, (batch, stage) in enumerate(((b, s) for b in (1, 2, 3) for s in STAGES), start=101):
        status = statuses.get((batch, stage), "SUCCESS")
        run_id = None if status == "PENDING" else run_ids.get((batch, stage), number)
        rows.append((*row(batch, stage, status, duration=Decimal("1.5"), started=NOW), run_id))
    return rows


@pytest.fixture
def database(monkeypatch):
    monkeypatch.setenv("DATASET", "dev")

    def use(**options):
        fake = Database(**options)
        monkeypatch.setattr(report, "connect", fake.connect)
        return fake

    return use


def test_plain_report_shows_the_table_and_exits_zero_even_when_incomplete(database, capsys):
    database(rows=latest({(2, "transform"): "FAILED"}))
    assert report.main([]) == 0
    out = capsys.readouterr().out
    assert out.startswith("database=retail_dev") and "COMPLETE" not in out
    assert len(out.splitlines()) == 2 + 12  # Header lines and the twelve stage runs; run_id is not shown.


def test_require_complete_passes_when_every_stage_last_succeeded(database, capsys):
    database(rows=latest())
    assert report.main(["--require-complete"]) == 0
    assert capsys.readouterr().out.splitlines()[-1] == (
        "COMPLETE: the latest attempt of all 12 stage runs of batches 1, 2, 3 is SUCCESS")


def test_require_complete_names_every_stage_that_did_not_succeed(database, capsys):
    database(rows=latest({(2, "transform"): "FAILED", (3, "ingest"): "PENDING", (3, "validate"): "RUNNING"}))
    assert report.main(["--require-complete"]) == 1
    assert capsys.readouterr().out.splitlines()[-1] == (
        "INCOMPLETE: batch 2 transform=FAILED; batch 3 ingest=PENDING; batch 3 validate=RUNNING")


def test_since_rejects_successes_that_are_older_than_the_run(database, capsys):
    # A backfill that ran nothing leaves the successes of an earlier run as the latest attempts.
    database(rows=latest(run_ids={(1, "ingest"): 3, (1, "validate"): 4}))
    assert report.main(["--require-complete", "--since", "4"]) == 1
    assert capsys.readouterr().out.splitlines()[-1] == (
        "INCOMPLETE: batch 1 ingest has no attempt after run_id 4; batch 1 validate has no attempt after run_id 4")
    database(rows=latest(run_ids={(batch, stage): 100 for batch in (1, 2, 3) for stage in STAGES}))
    assert report.main(["--require-complete", "--since", "99"]) == 0
    assert capsys.readouterr().out.splitlines()[-1].endswith("each with an attempt after run_id 99")


def test_since_zero_is_a_value_not_a_missing_option(database, capsys):
    # --last-run-id prints 0 for an empty ops.pipeline_run; --since 0 then still checks every run_id.
    database(rows=latest())
    assert report.main(["--require-complete", "--since", "0"]) == 0
    assert capsys.readouterr().out.splitlines()[-1] == (
        "COMPLETE: the latest attempt of all 12 stage runs of batches 1, 2, 3 is SUCCESS, "
        "each with an attempt after run_id 0")


def test_no_batch_is_not_complete(database, capsys):
    database(rows=[])
    assert report.main(["--require-complete"]) == 1
    assert capsys.readouterr().out.splitlines()[-1] == "INCOMPLETE: ops.batch holds no batch"


def test_last_run_id_needs_only_the_tables_of_00_common(database, capsys):
    database(present=report.TABLES, last=42)
    assert report.main(["--last-run-id"]) == 0
    assert capsys.readouterr().out == "42\n"


def test_missing_views_name_the_command_that_installs_them(database, capsys):
    database(present=report.TABLES + ("ops.v_last_success",))
    assert report.main(["--require-complete"]) == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err == ("report: ops.v_pipeline_status missing in retail_dev: "
                            "run DATASET=dev python -m retail.ops.views first\n")


def test_missing_ops_tables_point_to_the_database_init(database, capsys):
    database(present=("ops.batch",))
    assert report.main(["--last-run-id"]) == 2
    assert "ops.pipeline_run missing in retail_dev: apply sql/00_common.sql first" in capsys.readouterr().err


def test_a_connection_error_is_reported_in_one_line(database, capsys):
    database(error=psycopg.OperationalError("connection refused\n\tIs the server running?"))
    assert report.main([]) == 2
    assert capsys.readouterr().err == (
        "report: cannot read the run status: connection refused Is the server running?\n")


def test_an_unknown_dataset_is_reported_in_one_line(database, capsys):
    # retail.common refuses a DATASET outside the contract with a ValueError.
    database(error=ValueError("DATASET must be one of ['dev', 'fixture', 'lab', 'standard'], got 'prod'"))
    assert report.main(["--require-complete"]) == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err == ("report: cannot read the run status: "
                            "DATASET must be one of ['dev', 'fixture', 'lab', 'standard'], got 'prod'\n")


@pytest.mark.parametrize("argv", [["--since", "3"], ["--require-complete", "--since", "-1"],
                                  ["--require-complete", "--last-run-id"]])
def test_invalid_option_combinations(database, argv):
    database(rows=latest())
    with pytest.raises(SystemExit) as exit_info:
        report.main(argv)
    assert exit_info.value.code == 2
